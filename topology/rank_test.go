package topology

import (
	"fmt"
	"testing"

	"podweave/model"
)

func TestDomainsIncludeExhaustedNodesButExcludeOldGeneration(t *testing.T) {
	w := model.Empty()
	w.Nodes["a-old"] = model.NodeRecord{UID: "a-old", Zone: "c", Retired: true, Ready: false}
	w.Nodes["a"] = model.NodeRecord{UID: "a", Zone: "a", Ready: true, Allocatable: model.Res(model.ResourceCPU, 4, model.ResourceSlots, 5)}
	w.Nodes["b"] = model.NodeRecord{UID: "b", Zone: "b", Ready: true, Allocatable: model.Res(model.ResourceCPU, 2, model.ResourceSlots, 1)}
	w.Nodes["x"] = model.NodeRecord{UID: "x", Zone: "x", Ready: true, Taints: []string{"isolated"}}
	for i, n := range []string{"a", "a", "a-old", "b"} {
		uid := fmt.Sprintf("bound%d", i)
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "ns", Labels: model.Selector{"app": "app"}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: n, Requests: model.Res(model.ResourceCPU, 1, model.ResourceSlots, 1)}
	}
	p := model.PodSpec{UID: "incoming", Namespace: "ns", Requests: model.Res(model.ResourceCPU, 1, model.ResourceSlots, 1), Labels: model.Selector{"app": "app"},
		Spread: &model.SpreadRule{Selector: model.Selector{"app": "app"}, MaxSkew: 1}}
	plan := Rank(w, p)
	if len(plan.Domains) != 2 || plan.Domains[0].Resident != 2 || plan.Domains[1].Resident != 1 || plan.Selected != nil {
		t.Fatalf("topology view %+v", plan)
	}
	hyp := Domains(w, p).Hypothetical("a")
	if err := hyp.Remove("bound0"); err != nil {
		t.Fatal(err)
	}
	if c := hyp.Assess(p.UID); !c.Feasible || c.Skew != 1 {
		t.Fatalf("virtual removal %+v", c)
	}
}

func BenchmarkTopologyDomains(b *testing.B) {
	w := model.Empty()
	for i := range 5000 {
		id := fmt.Sprintf("node-%04d", i)
		w.Nodes[id] = model.NodeRecord{UID: id, Name: id, Zone: fmt.Sprintf("zone-%d", i%5), Ready: true, Allocatable: model.Res(model.ResourceCPU, 8000, model.ResourceMemory, 1<<30, model.ResourceSlots, 30)}
		for row := range 10 {
			uid := fmt.Sprintf("pod-%04d-%02d", i, row)
			w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "bench", Labels: model.Selector{"app": "workers"}}
			w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: id, Requests: model.Res(model.ResourceCPU, 100, model.ResourceMemory, 64, model.ResourceSlots, 1)}
		}
	}
	p := model.PodSpec{UID: "incoming", Namespace: "bench", Requests: model.Res(model.ResourceCPU, 50, model.ResourceMemory, 64, model.ResourceSlots, 1),
		Labels: model.Selector{"app": "workers"}, Spread: &model.SpreadRule{Selector: model.Selector{"app": "workers"}, MaxSkew: 2}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n := w.Nodes["node-0000"]
		if i%2 == 0 {
			n.Zone = "zone-1"
		} else {
			n.Zone = "zone-0"
		}
		w.Nodes[n.UID] = n
		plan := Rank(w, p)
		if len(plan.Domains) != 5 || plan.Selected == nil {
			b.Fatal("invalid plan")
		}
		var total int
		for _, d := range plan.Domains {
			total += d.Resident
		}
		if total != 50000 {
			b.Fatalf("counted %d residents", total)
		}
	}
}
