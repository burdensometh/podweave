package queue

import (
	"fmt"
	"testing"
	"time"

	"podweave/model"
)

func seededWorld() model.World {
	w := model.Empty()
	now := time.Unix(1000, 0).UTC()
	add := func(uid, ns string, sel model.Selector, req model.Vector, tolerates ...string) {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: ns, NodeSelector: sel, Requests: req, Tolerates: tolerates}
		w.Queue[uid] = model.QueueEntry{PodUID: uid, State: model.Parked, NotBefore: now, Failures: 1, Reason: "NoFit"}
	}
	add("plain-a", "ns-a", nil, model.Vector{CPU: 100, Slots: 1})
	add("plain-b", "ns-b", nil, model.Vector{CPU: 900, Slots: 1})
	add("pool-a-1", "ns-a", model.Selector{"pool": "a"}, model.Vector{CPU: 100, Slots: 1})
	add("pool-a-2", "ns-b", model.Selector{"pool": "a"}, model.Vector{CPU: 100, Slots: 1})
	add("pool-b", "ns-a", model.Selector{"pool": "b"}, model.Vector{CPU: 100, Slots: 1})
	add("two-pairs", "ns-a", model.Selector{"pool": "a", "tier": "gold"}, model.Vector{CPU: 100, Slots: 1})
	add("taint-ok", "ns-b", model.Selector{"pool": "b"}, model.Vector{CPU: 100, Slots: 1}, "dedicated")
	add("taint-no", "ns-a", model.Selector{"pool": "b"}, model.Vector{CPU: 100, Slots: 1})
	return w
}

// TestWakeIndexedMatchesFullScan proves the indexed path wakes exactly the rows,
// with exactly the reasons, that the reference full scan wakes, across node
// label, taint, capacity and namespace variation.
func TestWakeIndexedMatchesFullScan(t *testing.T) {
	nodes := []model.NodeRecord{
		{UID: "n-plain", Zone: "z", Ready: true, Allocatable: model.Vector{CPU: 1000, Slots: 10}},
		{UID: "n-pool-a", Zone: "z", Ready: true, Labels: model.Selector{"pool": "a"}, Allocatable: model.Vector{CPU: 1000, Slots: 10}},
		{UID: "n-pool-b-dedicated", Zone: "z", Ready: true, Labels: model.Selector{"pool": "b"}, Taints: []string{"dedicated"}, Allocatable: model.Vector{CPU: 1000, Slots: 10}},
		{UID: "n-tight", Zone: "z", Ready: true, Labels: model.Selector{"pool": "a"}, Allocatable: model.Vector{CPU: 150, Slots: 10}},
		{UID: "n-cordoned", Zone: "z", Ready: true, Labels: model.Selector{"pool": "a"}, CordonVersion: 1, Allocatable: model.Vector{CPU: 1000, Slots: 10}},
	}
	for _, node := range nodes {
		for _, namespace := range []string{"", "ns-a", "ns-b"} {
			n := node
			scan := seededWorld()
			indexed := seededWorld()
			indexed.RebuildParkedIndex()
			want := wakeScan(&scan, &n, namespace, "NodeChanged")
			got := WakeReport(&indexed, &n, namespace, "NodeChanged")
			if got.Woken != want.Woken {
				t.Fatalf("%s/%q woken %d != scan %d", n.UID, namespace, got.Woken, want.Woken)
			}
			for uid, row := range scan.Queue {
				other := indexed.Queue[uid]
				if row.State != other.State || row.Reason != other.Reason {
					t.Fatalf("%s/%q uid %s: indexed (%s,%s) != scan (%s,%s)",
						n.UID, namespace, uid, other.State, other.Reason, row.State, row.Reason)
				}
			}
			if n.Ready && !n.Retired && n.CordonVersion == 0 {
				if nc, ok := indexed.ParkedCandidates(&n); ok && len(nc) > len(scan.Queue) {
					t.Fatalf("%s: candidate superset too large", n.UID)
				}
			}
		}
	}
}

// TestParkedIndexRefilesWhenWaitingPodSelectorChanges proves a re-parked pod
// under a new selector is refiled, so a subsequent node update matches it under
// the same conditions the full scan would use.
func TestParkedIndexRefilesWhenWaitingPodSelectorChanges(t *testing.T) {
	index := model.BuildParkedIndex(seededWorld())
	w := seededWorld()
	pod := w.Pods["pool-b"]
	pod.NodeSelector = model.Selector{"pool": "c"}
	w.Pods["pool-b"] = pod
	w.Queue["pool-b"] = model.QueueEntry{PodUID: "pool-b", State: model.Parked, NotBefore: time.Unix(1000, 0), Failures: 1, Reason: "NoFit"}
	index.Update(w, "pool-b")

	nodeC := model.NodeRecord{UID: "n-c", Ready: true, Labels: model.Selector{"pool": "c"}, Allocatable: model.Vector{CPU: 1000, Slots: 10}}
	if !contains(index.Candidates(&nodeC), "pool-b") {
		t.Fatalf("refiled pod missing from new bucket: %v", index.Candidates(&nodeC))
	}
	nodeB := model.NodeRecord{UID: "n-b", Ready: true, Labels: model.Selector{"pool": "b"}, Allocatable: model.Vector{CPU: 1000, Slots: 10}}
	if contains(index.Candidates(&nodeB), "pool-b") {
		t.Fatalf("pod still filed under old selector: %v", index.Candidates(&nodeB))
	}
}

func contains(values []string, target string) bool {
	for _, v := range values {
		if v == target {
			return true
		}
	}
	return false
}

// TestParkedIndexExcludesClaimedAndFinished proves departing a parked state
// removes the pod from candidate enumeration.
func TestParkedIndexExcludesClaimedAndFinished(t *testing.T) {
	w := seededWorld()
	index := model.BuildParkedIndex(w)
	row := w.Queue["pool-a-1"]
	row.LeaveClaim(model.Claimed, "SchedulerClaimed")
	w.Queue["pool-a-1"] = row
	index.Update(w, "pool-a-1")
	node := model.NodeRecord{UID: "n", Ready: true, Labels: model.Selector{"pool": "a"}, Allocatable: model.Vector{CPU: 1000, Slots: 10}}
	for _, uid := range index.Candidates(&node) {
		if uid == "pool-a-1" {
			t.Fatal("claimed pod remained a candidate")
		}
	}
}

// TestWakeIndexedAllocationsAndBounds encodes the capacity requirement: with
// 10,000 parked entries of which only 100 match the changed node's shape, one
// update performs at most 1,000 eligibility checks and reports allocations.
func TestWakeIndexedAllocationsAndBounds(t *testing.T) {
	w := model.Empty()
	now := time.Unix(1000, 0).UTC()
	for i := range 10000 {
		uid := fmt.Sprintf("p-%05d", i)
		ns := fmt.Sprintf("namespace-%02d", i%100)
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: ns, NodeSelector: model.Selector{"pool": ns},
			Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}}
		w.Queue[uid] = model.QueueEntry{PodUID: uid, State: model.Parked, NotBefore: now, Failures: 1, Reason: "NoFit"}
	}
	w.RebuildParkedIndex()
	node := model.NodeRecord{UID: "node-1", Zone: "zone-a", Ready: true,
		Labels: model.Selector{"pool": "namespace-00"}, Allocatable: model.Vector{CPU: 400, Memory: 512, Slots: 10}}

	reset := func() {
		// Re-parking under the same selectors keeps the index valid, so only
		// queue state is restored; this isolates wake cost from index build.
		for uid, q := range w.Queue {
			q.State = model.Parked
			q.Reason = "NoFit"
			q.NotBefore = now
			w.Queue[uid] = q
		}
	}
	reset()
	stats := WakeReport(&w, &node, "", "NodeChanged")
	if stats.Woken != 100 {
		t.Fatalf("woken %d, want 100", stats.Woken)
	}
	if stats.Checks > 1000 {
		t.Fatalf("eligibility checks %d exceed 1000", stats.Checks)
	}
	// The reference full scan evaluates all 10,000 rows; the indexed path must
	// inspect far fewer while waking the identical set.
	reset()
	baseline := wakeScan(&w, &node, "", "NodeChanged")
	if baseline.Woken != stats.Woken || baseline.Checks != 10000 {
		t.Fatalf("baseline woken=%d checks=%d", baseline.Woken, baseline.Checks)
	}
	allocs := testing.AllocsPerRun(20, func() {
		reset()
		stats = WakeReport(&w, &node, "", "NodeChanged")
		if stats.Woken != 100 {
			panic("wake count changed")
		}
	})
	t.Logf("checks=%d baselineChecks=%d allocs/op=%.1f", stats.Checks, baseline.Checks, allocs)
}

func BenchmarkWakeParkedIndexed(b *testing.B) {
	world := model.Empty()
	now := time.Unix(1000, 0).UTC()
	for i := range 10000 {
		uid := fmt.Sprintf("p-%05d", i)
		ns := fmt.Sprintf("namespace-%02d", i%100)
		world.Pods[uid] = model.PodSpec{UID: uid, Namespace: ns, NodeSelector: model.Selector{"pool": ns},
			Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}}
		world.Queue[uid] = model.QueueEntry{PodUID: uid, State: model.Parked, NotBefore: now}
	}
	world.RebuildParkedIndex()
	node := model.NodeRecord{UID: "node-1", Zone: "zone-a", Ready: true,
		Labels: model.Selector{"pool": "namespace-00"}, Allocatable: model.Vector{CPU: 400, Memory: 512, Slots: 10}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if woken := Wake(&world, &node, "", "NodeChanged"); woken != 100 {
			b.Fatalf("woken %d", woken)
		}
		b.StopTimer()
		for uid, q := range world.Queue {
			q.State = model.Parked
			world.Queue[uid] = q
		}
		world.RebuildParkedIndex()
		b.StartTimer()
	}
}
