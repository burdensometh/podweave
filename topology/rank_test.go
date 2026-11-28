package topology

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"podweave/model"
)

func TestDomainsIncludeExhaustedNodesButExcludeOldGeneration(t *testing.T) {
	w := model.Empty()
	w.Nodes["a-old"] = model.NodeRecord{UID: "a-old", Zone: "c", Retired: true, Ready: false}
	w.Nodes["a"] = model.NodeRecord{UID: "a", Zone: "a", Ready: true, Allocatable: model.Vector{CPU: 4, Slots: 5}}
	w.Nodes["b"] = model.NodeRecord{UID: "b", Zone: "b", Ready: true, Allocatable: model.Vector{CPU: 2, Slots: 1}}
	w.Nodes["x"] = model.NodeRecord{UID: "x", Zone: "x", Ready: true, Taints: []string{"isolated"}}
	for i, n := range []string{"a", "a", "a-old", "b"} {
		uid := fmt.Sprintf("bound%d", i)
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "ns", Labels: model.Selector{"app": "app"}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: n, Requests: model.Vector{CPU: 1, Slots: 1}}
	}
	p := model.PodSpec{UID: "incoming", Namespace: "ns", Requests: model.Vector{CPU: 1, Slots: 1}, Labels: model.Selector{"app": "app"},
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

func rackWorld() model.World {
	w := model.Empty()
	racks := map[string]string{"n1": "r1", "n2": "r2", "n3": "r1", "n4": "r2"}
	zones := map[string]string{"n1": "a", "n2": "a", "n3": "b", "n4": "b"}
	for uid, zone := range zones {
		w.Nodes[uid] = model.NodeRecord{UID: uid, Zone: zone, Rack: racks[uid], Ready: true,
			Allocatable: model.Vector{CPU: 4, Slots: 4}}
	}
	for uid, node := range map[string]string{"res1": "n1", "res2": "n3"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "ns", Labels: model.Selector{"app": "x"}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: node, Requests: model.Vector{CPU: 1, Slots: 1}}
	}
	return w
}

func spreadPod(rule *model.RackRule) model.PodSpec {
	return model.PodSpec{UID: "incoming", Namespace: "ns", Requests: model.Vector{CPU: 1, Slots: 1},
		Labels: model.Selector{"app": "x"},
		Spread: &model.SpreadRule{Selector: model.Selector{"app": "x"}, MaxSkew: 2, Rack: rule}}
}

func TestRackAndZoneRulesMustBothPass(t *testing.T) {
	plan := Rank(rackWorld(), spreadPod(&model.RackRule{MaxSkew: 1}))
	if plan.Selected == nil || plan.Selected.NodeUID != "n2" {
		t.Fatalf("selection %+v", plan.Selected)
	}
	if len(plan.Racks) != 4 {
		t.Fatalf("rack evidence %+v", plan.Racks)
	}
	for i, want := range []Domain{{Zone: "a", Rack: "r1", Members: 1, Resident: 1}, {Zone: "a", Rack: "r2", Members: 1},
		{Zone: "b", Rack: "r1", Members: 1, Resident: 1}, {Zone: "b", Rack: "r2", Members: 1}} {
		if plan.Racks[i] != want {
			t.Fatalf("rack row %d: got %+v want %+v", i, plan.Racks[i], want)
		}
	}
	reasons := map[string]string{}
	for _, c := range plan.Candidates {
		reasons[c.NodeUID] = c.Reason
	}
	// n1 and n3 pass the zone rule (skew 1 <= 2) but their racks already hold a replica.
	if reasons["n1"] != RackSpreadViolation || reasons["n3"] != RackSpreadViolation {
		t.Fatalf("rack rule not enforced: %+v", reasons)
	}
	if reasons["n2"] != Fits || reasons["n4"] != Fits {
		t.Fatalf("balanced racks rejected: %+v", reasons)
	}
}

func TestRackHypothesisDeductsOnlyMatchingVictims(t *testing.T) {
	w := model.Empty()
	w.Nodes["n1"] = model.NodeRecord{UID: "n1", Zone: "a", Rack: "r1", Ready: true, Allocatable: model.Vector{CPU: 2, Slots: 2}}
	w.Nodes["n2"] = model.NodeRecord{UID: "n2", Zone: "a", Rack: "r2", Ready: true, Allocatable: model.Vector{CPU: 2, Slots: 2}}
	w.Pods["match"] = model.PodSpec{UID: "match", Namespace: "ns", Labels: model.Selector{"app": "x"}}
	w.Bindings["match"] = model.Binding{PodUID: "match", NodeUID: "n1", Requests: model.Vector{CPU: 1, Slots: 1}}
	w.Pods["other"] = model.PodSpec{UID: "other", Namespace: "ns", Labels: model.Selector{"app": "y"}}
	w.Bindings["other"] = model.Binding{PodUID: "other", NodeUID: "n1", Requests: model.Vector{CPU: 1, Slots: 1}}
	p := spreadPod(&model.RackRule{MaxSkew: 1})
	p.Spread.MaxSkew = 1
	hyp := Domains(w, p).Hypothetical("n1")
	if err := hyp.Remove("other"); err != nil {
		t.Fatal(err)
	}
	// The non-matching victim frees capacity but must not deduct domain residents.
	if c := hyp.Assess(p.UID); c.Feasible || c.Reason != RackSpreadViolation {
		t.Fatalf("non-matching victim changed water levels: %+v", c)
	}
	if err := hyp.Remove("match"); err != nil {
		t.Fatal(err)
	}
	c := hyp.Assess(p.UID)
	if !c.Feasible || c.Skew != 1 || c.RackSkew != 1 {
		t.Fatalf("matching victim did not release both domains: %+v", c)
	}
	racks := hyp.RackEvidence()
	if len(racks) != 2 || racks[0].Resident != 0 || racks[1].Resident != 0 {
		t.Fatalf("rack evidence %+v", racks)
	}
}

func TestPodsWithoutRackRuleKeepOriginalPlan(t *testing.T) {
	plan := Rank(rackWorld(), spreadPod(nil))
	// Zone-only ranking packs onto n1 (smallest remaining vector); the rack
	// resident on n1 must not influence a pod that never configured the rule.
	if plan.Selected == nil || plan.Selected.NodeUID != "n1" {
		t.Fatalf("legacy selection %+v", plan.Selected)
	}
	if plan.Racks != nil {
		t.Fatalf("racks leaked into legacy plan %+v", plan.Racks)
	}
	data, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte("rack")) {
		t.Fatalf("legacy plan JSON mentions racks: %s", data)
	}
}

func BenchmarkTopologyDomains(b *testing.B) {
	w := model.Empty()
	for i := range 5000 {
		id := fmt.Sprintf("node-%04d", i)
		w.Nodes[id] = model.NodeRecord{UID: id, Name: id, Zone: fmt.Sprintf("zone-%d", i%5), Ready: true, Allocatable: model.Vector{CPU: 8000, Memory: 1 << 30, Slots: 30}}
		for row := range 10 {
			uid := fmt.Sprintf("pod-%04d-%02d", i, row)
			w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "bench", Labels: model.Selector{"app": "workers"}}
			w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: id, Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}}
		}
	}
	p := model.PodSpec{UID: "incoming", Namespace: "bench", Requests: model.Vector{CPU: 50, Memory: 64, Slots: 1},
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
