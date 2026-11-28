package topology

import (
	"testing"

	"podweave/model"
)

func TestRankGangSpreadsMembersAcrossZones(t *testing.T) {
	w := model.Empty()
	for _, id := range []string{"a-1", "b-1", "c-1"} {
		w.Nodes[id] = model.NodeRecord{UID: id, Zone: id[:1], Ready: true,
			Allocatable: model.Vector{CPU: 1000, Memory: 1024, Slots: 4}}
	}
	selector := model.Selector{"app": "web"}
	gang := &model.GangRef{Name: "web", Size: 3}
	for _, uid := range []string{"web-a", "web-b", "web-c"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "demo", Name: uid, Priority: 5,
			Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}, Labels: selector, Gang: gang,
			Spread: &model.SpreadRule{Selector: selector, MaxSkew: 1}, ResourceVersion: 1}
		w.Queue[uid] = model.QueueEntry{PodUID: uid, PodVersion: 1, State: model.Admitted, Gang: model.GangOf(w.Pods[uid])}
	}
	group, ok := model.LiveGang(w, model.GangKey("demo", "web"))
	if !ok {
		t.Fatal("group missing")
	}
	plan := RankGang(w, group)
	if !plan.Feasible || len(plan.Members) != 3 {
		t.Fatalf("gang plan infeasible: %+v", plan)
	}
	zones := map[string]bool{}
	for _, member := range plan.Members {
		if member.Selected == nil {
			t.Fatalf("member %s has no placement", member.PodUID)
		}
		zones[w.Nodes[member.Selected.NodeUID].Zone] = true
	}
	if len(zones) != 3 {
		t.Fatalf("gang members did not spread across distinct zones: %v", zones)
	}
}

func TestRankGangInfeasibleWhenAnyMemberFails(t *testing.T) {
	w := model.Empty()
	w.Nodes["solo"] = model.NodeRecord{UID: "solo", Zone: "a", Ready: true,
		Allocatable: model.Vector{CPU: 150, Memory: 1024, Slots: 2}}
	gang := &model.GangRef{Name: "web", Size: 2}
	for _, uid := range []string{"web-a", "web-b"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "demo", Name: uid,
			Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}, Gang: gang, ResourceVersion: 1}
		w.Queue[uid] = model.QueueEntry{PodUID: uid, PodVersion: 1, State: model.Admitted, Gang: model.GangOf(w.Pods[uid])}
	}
	group, _ := model.LiveGang(w, model.GangKey("demo", "web"))
	plan := RankGang(w, group)
	if plan.Feasible {
		t.Fatal("two 100-CPU members fit a 150-CPU node")
	}
	if plan.Reason != InsufficientCapacity {
		t.Fatalf("expected capacity rejection, got %q", plan.Reason)
	}
}
