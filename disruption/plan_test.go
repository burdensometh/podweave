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

func TestPreemptionEvictsOnlyAfterBothDomainsPass(t *testing.T) {
	w := model.Empty()
	w.Nodes["n1"] = model.NodeRecord{UID: "n1", Zone: "a", Rack: "r1", Ready: true, Allocatable: model.Vector{CPU: 2000, Slots: 2}}
	w.Nodes["n2"] = model.NodeRecord{UID: "n2", Zone: "b", Rack: "r2", Ready: true, Allocatable: model.Vector{CPU: 2000, Slots: 2}}
	w.Nodes["n3"] = model.NodeRecord{UID: "n3", Zone: "a", Rack: "r2", Ready: true, Allocatable: model.Vector{CPU: 2000, Slots: 2}}
	resident := func(uid, node string, priority int, app string) {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "s", Priority: priority, Labels: model.Selector{"app": app}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: node, Requests: model.Vector{CPU: 1000, Slots: 1}}
	}
	resident("v-other", "n1", 1, "y")
	resident("v-match", "n1", 2, "x")
	resident("ext", "n2", 100, "x")
	resident("fill", "n2", 100, "z")
	pod := model.PodSpec{UID: "high", Namespace: "s", Priority: 10, Requests: model.Vector{CPU: 1000, Slots: 1},
		Labels: model.Selector{"app": "x"},
		Spread: &model.SpreadRule{Selector: model.Selector{"app": "x"}, MaxSkew: 1, Rack: &model.RackRule{MaxSkew: 1}}}
	plan := Plan(w, pod)
	if plan.Selected == nil || plan.Selected.NodeUID != "n1" {
		t.Fatalf("selection %+v reason %s", plan.Selected, plan.Reason)
	}
	// Removing only the non-matching v-other balances the zone but not rack a/r1,
	// so the eviction set must grow to the matching victim before it is emitted.
	if len(plan.Selected.Victims) != 2 || plan.Selected.Victims[0] != "v-other" || plan.Selected.Victims[1] != "v-match" {
		t.Fatalf("victims %+v", plan.Selected.Victims)
	}
	var rackResident int
	for _, d := range plan.Selected.Racks {
		if d.Zone == "a" && d.Rack == "r1" {
			rackResident = d.Resident
		}
	}
	if len(plan.Selected.Racks) != 3 || rackResident != 0 {
		t.Fatalf("hypothetical racks %+v", plan.Selected.Racks)
	}
}

func TestPreemptionSkipsWhenRackDomainCannotPass(t *testing.T) {
	w := model.Empty()
	w.Nodes["n1"] = model.NodeRecord{UID: "n1", Zone: "a", Rack: "r1", Ready: true, Allocatable: model.Vector{CPU: 2000, Slots: 2}}
	w.Nodes["n2"] = model.NodeRecord{UID: "n2", Zone: "b", Rack: "r2", Ready: true, Allocatable: model.Vector{CPU: 2000, Slots: 2}}
	w.Nodes["n3"] = model.NodeRecord{UID: "n3", Zone: "a", Rack: "r2", Ready: true, Allocatable: model.Vector{CPU: 2000, Slots: 2}}
	resident := func(uid, node string, priority int, app string) {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "s", Priority: priority, Labels: model.Selector{"app": app}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: node, Requests: model.Vector{CPU: 1000, Slots: 1}}
	}
	resident("v-other", "n1", 1, "y")
	resident("stuck", "n1", 100, "x")
	resident("ext", "n2", 100, "x")
	resident("fill", "n2", 100, "z")
	pod := model.PodSpec{UID: "high", Namespace: "s", Priority: 10, Requests: model.Vector{CPU: 1000, Slots: 1},
		Labels: model.Selector{"app": "x"},
		Spread: &model.SpreadRule{Selector: model.Selector{"app": "x"}, MaxSkew: 1, Rack: &model.RackRule{MaxSkew: 1}}}
	plan := Plan(w, pod)
	// The unevictable matching resident keeps rack a/r1 above the floor, so no
	// eviction set is produced even though the zone rule could be satisfied.
	if plan.Selected != nil || plan.Reason != "NoPreemptionFit" {
		t.Fatalf("evictions generated without both domains: %+v", plan.Selected)
	}
	if len(plan.Candidates) != 3 || plan.Candidates[0].Reason != "RackSpreadViolation" {
		t.Fatalf("candidates %+v", plan.Candidates)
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
