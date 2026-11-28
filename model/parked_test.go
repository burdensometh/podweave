package model

import (
	"fmt"
	"testing"
	"time"
)

// TestParkedIndexUpdateMatchesRebuild exercises the incremental maintenance the
// store performs: each step changes queue/pod state and calls Update for the
// touched UIDs, and the resulting candidates must always equal a cold rebuild.
func TestParkedIndexUpdateMatchesRebuild(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	w := Empty()
	for i := range 50 {
		uid := fmt.Sprintf("p-%02d", i)
		ns := fmt.Sprintf("ns-%d", i%5)
		w.Pods[uid] = PodSpec{UID: uid, Namespace: ns, NodeSelector: Selector{"pool": ns}, Requests: Vector{CPU: 1, Slots: 1}}
		state := Parked
		if i%3 == 0 {
			state = Admitted
		}
		w.Queue[uid] = QueueEntry{PodUID: uid, State: state, Failures: 1, NotBefore: now, Reason: "NoFit"}
	}
	index := BuildParkedIndex(w)
	nodes := []*NodeRecord{
		{UID: "none", Ready: true},
		{UID: "ns0", Ready: true, Labels: Selector{"pool": "ns-0"}},
		{UID: "ns3", Ready: true, Labels: Selector{"pool": "ns-3"}},
		{UID: "all", Ready: true, Labels: Selector{"pool": "ns-0", "other": "x"}},
	}
	check := func(step string) {
		rebuilt := BuildParkedIndex(w)
		for _, node := range nodes {
			got, want := index.Candidates(node), rebuilt.Candidates(node)
			if len(got) != len(want) {
				t.Fatalf("%s node %s: %v != rebuild %v", step, node.UID, got, want)
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("%s node %s [%d]: %s != rebuild %s", step, node.UID, i, got[i], want[i])
				}
			}
		}
	}
	check("initial")

	// Park the admitted ones.
	var touched []string
	for i := 0; i < 50; i += 3 {
		uid := fmt.Sprintf("p-%02d", i)
		row := w.Queue[uid]
		row.State, row.Reason = Parked, "NoFit"
		w.Queue[uid] = row
		touched = append(touched, uid)
	}
	for _, uid := range touched {
		index.Update(w, uid)
	}
	check("park")

	// Claim half of the parked rows (they leave the index).
	touched = touched[:0]
	for i := 1; i < 50; i += 2 {
		uid := fmt.Sprintf("p-%02d", i)
		row := w.Queue[uid]
		if row.State != Parked {
			continue
		}
		row.LeaveClaim(Claimed, "SchedulerClaimed")
		w.Queue[uid] = row
		touched = append(touched, uid)
	}
	for _, uid := range touched {
		index.Update(w, uid)
	}
	check("claim")

	// Re-park a claimed row under a brand-new selector; the pod table changes
	// too, and both UID streams are reconciled.
	uid := "p-01"
	pod := w.Pods[uid]
	pod.NodeSelector = Selector{"pool": "fresh"}
	w.Pods[uid] = pod
	row := w.Queue[uid]
	row.State, row.Reason = Parked, "NoFit"
	w.Queue[uid] = row
	index.Update(w, uid)
	check("reselect")
	fresh := &NodeRecord{UID: "fresh", Ready: true, Labels: Selector{"pool": "fresh"}}
	for _, candidate := range index.Candidates(fresh) {
		if candidate == uid {
			return
		}
	}
	t.Fatalf("re-parked pod %s not found under its new selector", uid)
}
