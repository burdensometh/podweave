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

func BenchmarkVictimPrefix(b *testing.B) {
	w := model.Empty()
	for i := range 200 {
		uid := fmt.Sprintf("node-%03d", i)
		cpu := int64(8000)
		if i == 199 {
			cpu += 1000
		}
		w.Nodes[uid] = model.NodeRecord{UID: uid, Ready: true, Zone: fmt.Sprintf("zone-%d", i%5),
			Allocatable: model.Res(model.ResourceCPU, cpu, model.ResourceMemory, 64<<20, model.ResourceSlots, 8)}
		for j := range 8 {
			id := fmt.Sprintf("victim-%03d-%d", i, j)
			w.Pods[id] = model.PodSpec{UID: id, Namespace: "bench", Priority: j}
			w.Bindings[id] = model.Binding{PodUID: id, NodeUID: uid, Requests: model.Res(model.ResourceCPU, 1000, model.ResourceMemory, 1<<20, model.ResourceSlots, 1), Ready: true}
		}
	}
	p := model.PodSpec{UID: "high", Namespace: "bench", Priority: 100, Requests: model.Res(model.ResourceCPU, 9000, model.ResourceMemory, 1, model.ResourceSlots, 1)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		plan := Plan(w, p)
		if plan.Selected == nil || plan.Selected.NodeUID != "node-199" || plan.PrefixChecks != 1600 {
			b.Fatalf("unexpected result %+v with %d checks", plan.Selected, plan.PrefixChecks)
		}
	}
}
