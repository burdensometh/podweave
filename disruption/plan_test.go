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

func TestPercentageBudgetRoundsUpAndFreezesItsEvidence(t *testing.T) {
	w := model.Empty()
	w.Nodes["n"] = model.NodeRecord{UID: "n", Ready: true}
	for _, uid := range []string{"a", "b", "c"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "s", Labels: model.Selector{"app": "worker"}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: "n", Ready: true}
	}
	// 50% of 3 rounds up to 2, so evicting a single one is the largest removal
	// that still leaves the floor intact; evicting two would break it.
	w.PDBs["pct"] = model.PDB{UID: "pct", Namespace: "s", Selector: model.Selector{"app": "worker"},
		MinAvailablePercent: 50, ExpectedReplicas: 3}
	population := Count(w)
	checks := population.Current()
	if len(checks) != 1 || checks[0].MinAvailable != 2 || checks[0].MinAvailablePercent != 50 || checks[0].ExpectedReplicas != 3 {
		t.Fatalf("current percentage evidence %+v", checks)
	}
	checked, blocked := population.Evict([]string{"a"})
	if len(blocked) != 0 || len(checked) != 1 || checked[0].MinAvailable != 2 {
		t.Fatalf("single eviction check %+v blocked %+v", checked, blocked)
	}
	checked, blocked = population.Evict([]string{"a", "b"})
	if len(blocked) != 1 || blocked[0] != "pct" || checked[0].MinAvailable != 2 {
		t.Fatalf("paired eviction should exhaust the floor: %+v blocked %+v", checked, blocked)
	}
	// Changing the budget only affects later decisions: the previously stored
	// evidence rows in receipts are left untouched, while Count recomputes the
	// floor from the new percent and records it for the new decision.
	w.PDBs["pct"] = model.PDB{UID: "pct", Namespace: "s", Selector: model.Selector{"app": "worker"},
		MinAvailablePercent: 33, ExpectedReplicas: 3}
	relaxed := Count(w)
	_, blocked = relaxed.Evict([]string{"a", "b"})
	if len(blocked) != 0 {
		t.Fatalf("lowered percentage should permit the same eviction: blocked %+v", blocked)
	}
	if relaxed.Current()[0].MinAvailable != 1 || relaxed.Current()[0].MinAvailablePercent != 33 {
		t.Fatalf("new decision did not reround: %+v", relaxed.Current())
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
