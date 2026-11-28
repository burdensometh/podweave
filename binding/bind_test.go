package binding

import (
	"testing"

	"podweave/model"
	"podweave/topology"
)

func TestCanCommitRejudgesRackWaterLevels(t *testing.T) {
	w := model.Empty()
	w.Nodes["n1"] = model.NodeRecord{UID: "n1", Zone: "a", Rack: "r1", Ready: true, Allocatable: model.Vector{CPU: 4, Slots: 4}}
	w.Nodes["n2"] = model.NodeRecord{UID: "n2", Zone: "a", Rack: "r2", Ready: true, Allocatable: model.Vector{CPU: 4, Slots: 4}}
	p := model.PodSpec{UID: "p", Namespace: "ns", Requests: model.Vector{CPU: 1, Slots: 1}, Labels: model.Selector{"app": "x"},
		Spread: &model.SpreadRule{Selector: model.Selector{"app": "x"}, MaxSkew: 1, Rack: &model.RackRule{MaxSkew: 1}}}
	w.Pods["p"] = p
	n := model.Nomination{ID: "op", PodUID: "p", NodeUID: "n1", NodeVersion: 1, Attempt: 1,
		Requests: p.Requests, Held: p.Requests, State: model.NominationActive}
	if ok, reason := CanCommit(w, n); !ok {
		t.Fatalf("nomination at plan-time water levels should commit: %s", reason)
	}
	// A matching replica lands in rack r1 after the nomination was planned.
	w.Pods["sneak"] = model.PodSpec{UID: "sneak", Namespace: "ns", Labels: model.Selector{"app": "x"}}
	w.Bindings["sneak"] = model.Binding{PodUID: "sneak", NodeUID: "n1", Requests: model.Vector{CPU: 1, Slots: 1}}
	if ok, reason := CanCommit(w, n); ok || reason != topology.RackSpreadViolation {
		t.Fatalf("old nomination decided binding at new water levels: %v %s", ok, reason)
	}
	// A pod that never configured the rack rule is unaffected by the same change.
	legacy := p
	legacy.UID = "legacy"
	legacy.Spread = &model.SpreadRule{Selector: model.Selector{"app": "x"}, MaxSkew: 1}
	w.Pods["legacy"] = legacy
	ln := n
	ln.PodUID = "legacy"
	if ok, reason := CanCommit(w, ln); !ok {
		t.Fatalf("legacy nomination lost original commit behavior: %s", reason)
	}
}
