package disruption

import (
	"fmt"
	"testing"

	"podweave/model"
)

func TestPDBReadyHeldResolvesAgainstAllMatchingBudgets(t *testing.T) {
	w := model.Empty()
	w.Nodes["n"] = model.NodeRecord{UID: "n", Ready: true}
	for _, uid := range []string{"a", "b", "c"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "s", Labels: model.Selector{"app": "worker"}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: "n", Ready: true}
	}
	pod := w.Pods["b"]
	pod.Labels["tier"] = "critical"
	w.Pods["b"] = pod
	w.PDBs["a"] = model.PDB{UID: "a", Namespace: "s", Selector: model.Selector{"app": "worker"}, MinAvailable: 1}
	w.PDBs["b"] = model.PDB{UID: "b", Namespace: "s", Selector: model.Selector{"tier": "critical"}, MinAvailable: 1}
	w.Evictions["held"] = model.EvictionReceipt{ID: "held", PodUID: "a", State: model.EvictionAccepted}
	checked, blocked := Count(w).Evict([]string{"b", "b"})
	if len(checked) != 2 || checked[0].Held != 1 || checked[0].New != 1 || len(blocked) != 1 || blocked[0] != "b" {
		t.Fatalf("overlapping checks: %+v, blocked %+v", checked, blocked)
	}
	delete(w.Bindings, "a")
	receipt := w.Evictions["held"]
	receipt.State = model.EvictionTerminated
	w.Evictions["held"] = receipt
	checked, _ = Count(w).Evict([]string{"c"})
	if len(checked) != 1 || checked[0].Held != 0 || checked[0].Ready != 2 {
		t.Fatalf("settled check %+v", checked)
	}
}

func TestPreemptionRespectsAffinityAnchorZone(t *testing.T) {
	w := model.Empty()
	// Two zones, each with one node holding a full low-priority victim.
	for _, id := range []string{"na", "nb"} {
		zone := "zone-a"
		if id == "nb" {
			zone = "zone-b"
		}
		w.Nodes[id] = model.NodeRecord{UID: id, Name: id, Zone: zone, Ready: true,
			Allocatable: model.Vector{CPU: 101, Memory: 1 << 20, Slots: 2}}
		victim := "victim-" + id
		w.Pods[victim] = model.PodSpec{UID: victim, Namespace: "demo", Priority: 0}
		w.Bindings[victim] = model.Binding{PodUID: victim, NodeUID: id,
			Requests: model.Vector{CPU: 100, Slots: 1}, Ready: true}
	}
	// A Ready anchor sits in zone-b; the high pod must only preempt there.
	w.Pods["anchor"] = model.PodSpec{UID: "anchor", Namespace: "demo", Labels: model.Selector{"app": "web"}}
	w.Bindings["anchor"] = model.Binding{PodUID: "anchor", NodeUID: "nb", Requests: model.Vector{CPU: 1, Slots: 1}, Ready: true}
	pod := model.PodSpec{UID: "high", Name: "high", Namespace: "demo", Priority: 100,
		Labels: model.Selector{"app": "web"}, Requests: model.Vector{CPU: 50, Slots: 1},
		Affinity: &model.AffinityRule{Selector: model.Selector{"app": "web"}}}
	plan := Plan(w, pod)
	if plan.Selected == nil || plan.Selected.NodeUID != "nb" {
		t.Fatalf("preemption should target the anchor zone only: %+v", plan.Selected)
	}
	for _, c := range plan.Candidates {
		if c.NodeUID == "na" && c.Reason != "AffinityMismatch" {
			t.Fatalf("non-anchor candidate should be AffinityMismatch: %+v", c)
		}
	}
}

func BenchmarkVictimPrefix(b *testing.B) {
	w := model.Empty()
	for i := range 200 {
		uid := fmt.Sprintf("node-%03d", i)
		cpu := int64(8000)
		if i == 199 {
			cpu += 1000
		}
		w.Nodes[uid] = model.NodeRecord{UID: uid, Ready: true, Zone: fmt.Sprintf("zone-%d", i%5),
			Allocatable: model.Vector{CPU: cpu, Memory: 64 << 20, Slots: 8}}
		for j := range 8 {
			id := fmt.Sprintf("victim-%03d-%d", i, j)
			w.Pods[id] = model.PodSpec{UID: id, Namespace: "bench", Priority: j}
			w.Bindings[id] = model.Binding{PodUID: id, NodeUID: uid, Requests: model.Vector{CPU: 1000, Memory: 1 << 20, Slots: 1}, Ready: true}
		}
	}
	p := model.PodSpec{UID: "high", Namespace: "bench", Priority: 100, Requests: model.Vector{CPU: 9000, Memory: 1, Slots: 1}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plan := Plan(w, p)
		if plan.Selected == nil || plan.Selected.NodeUID != "node-199" || plan.PrefixChecks != 1600 {
			b.Fatalf("unexpected result %+v with %d checks", plan.Selected, plan.PrefixChecks)
		}
	}
}
