package disruption

import (
	"testing"

	"podweave/model"
)

func nodeRecord(uid, zone string, cpu, slots int64) model.NodeRecord {
	return model.NodeRecord{UID: uid, Name: uid, Zone: zone, Ready: true,
		Allocatable: model.Vector{CPU: cpu, Memory: 1 << 30, Slots: slots}}
}

func readyBinding(podUID, nodeUID string, cpu int64) model.Binding {
	return model.Binding{PodUID: podUID, NodeUID: nodeUID, ResourceVersion: 1,
		Requests: model.Vector{CPU: cpu, Memory: 128, Slots: 1}, Ready: true}
}

func relocationWorld() model.World {
	w := model.Empty()
	// Two zones, three uncordoned destination nodes plus the drain node.
	w.Nodes["drain"] = nodeRecord("drain", "zone-a", 2000, 8)
	w.Nodes["a1"] = nodeRecord("a1", "zone-a", 2000, 8)
	w.Nodes["b1"] = nodeRecord("b1", "zone-b", 2000, 8)
	w.Nodes["b2"] = nodeRecord("b2", "zone-b", 2000, 8)
	w.Drains["drain"] = model.Drain{NodeUID: "drain", CordonVersion: 1, ResourceVersion: 1, Phase: model.DrainEvicting}
	for _, uid := range []string{"p1", "p2"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Name: uid, Namespace: "ns", Priority: 0,
			Requests: model.Vector{CPU: 500, Memory: 128, Slots: 1}, Labels: model.Selector{"app": "x"}}
		w.Bindings[uid] = readyBinding(uid, "drain", 500)
	}
	return w
}

func TestPlanRelocationLandsWholeBatchOnDistinctCapacity(t *testing.T) {
	w := relocationWorld()
	plan, err := PlanRelocation(w, "drain", DrainBatch(w, "drain"))
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Feasible || plan.BatchSize != 2 || plan.Limit != RelocationBatchLimit {
		t.Fatalf("plan should be feasible: %+v", plan)
	}
	// Each landing is real and the joint claims never exceed any node's slots:
	// one slot is never claimed by two replacements at once.
	claims := map[string]int64{}
	for _, a := range plan.Assignments {
		if a.NodeUID == "" || a.Reason != "Fits" {
			t.Fatalf("assignment missing landing: %+v", a)
		}
		claims[a.NodeUID]++
	}
	for node, claimed := range claims {
		if claimed > w.Nodes[node].Allocatable.Slots {
			t.Fatalf("node %s had %d slots claimed twice: %+v", node, claimed, plan.Assignments)
		}
	}
}

func TestPlanRelocationIsReadOnly(t *testing.T) {
	w := relocationWorld()
	before := len(w.Evictions)
	if _, err := PlanRelocation(w, "drain", DrainBatch(w, "drain")); err != nil {
		t.Fatal(err)
	}
	if len(w.Evictions) != before {
		t.Fatal("read-only precheck created an eviction")
	}
}

func TestPlanRelocationRejectsWhenOneSlotServesTwoReplacements(t *testing.T) {
	w := relocationWorld()
	// Only one destination node with a single free slot can host both pods.
	for uid := range w.Nodes {
		if uid != "drain" && uid != "b1" {
			delete(w.Nodes, uid)
		}
	}
	b1 := w.Nodes["b1"]
	b1.Allocatable.Slots = 1
	w.Nodes["b1"] = b1
	plan, err := PlanRelocation(w, "drain", DrainBatch(w, "drain"))
	if err != nil {
		t.Fatal(err)
	}
	if plan.Feasible {
		t.Fatalf("batch must not double-claim the single slot: %+v", plan.Assignments)
	}
	blocked := 0
	for _, a := range plan.Assignments {
		if a.NodeUID == "" {
			blocked++
			if a.Reason != "InsufficientCapacity" {
				t.Fatalf("expected capacity blocker, got %q", a.Reason)
			}
		}
	}
	if blocked == 0 {
		t.Fatal("expected at least one blocked assignment")
	}
}

func TestPlanRelocationHonorsBatchLimit(t *testing.T) {
	w := relocationWorld()
	delete(w.Bindings, "p2")
	delete(w.Pods, "p2")
	for i := range RelocationBatchLimit + 2 {
		uid := "r" + string(rune('a'+i))
		w.Pods[uid] = model.PodSpec{UID: uid, Name: uid, Namespace: "ns",
			Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}}
		w.Bindings[uid] = readyBinding(uid, "drain", 100)
	}
	batch := DrainBatch(w, "drain")
	if len(batch) != RelocationBatchLimit {
		t.Fatalf("batch cap = %d, want %d", len(batch), RelocationBatchLimit)
	}
	plan, err := PlanRelocation(w, "drain", batch)
	if err != nil {
		t.Fatal(err)
	}
	if plan.BatchSize != RelocationBatchLimit || len(plan.Assignments) != RelocationBatchLimit {
		t.Fatalf("plan must evaluate exactly one capped batch: %+v", plan)
	}
}

func TestPlanRelocationBlocksOnJointBudget(t *testing.T) {
	w := relocationWorld()
	// Three ready matching replicas; floor of two tolerates one eviction but
	// rejects the two-pod batch, proving the budgets are checked jointly.
	w.Pods["p3"] = model.PodSpec{UID: "p3", Name: "p3", Namespace: "ns",
		Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}, Labels: model.Selector{"app": "x"}}
	w.Bindings["p3"] = readyBinding("p3", "b2", 100)
	w.PDBs["p"] = model.PDB{UID: "p", Namespace: "ns", Name: "p",
		Selector: model.Selector{"app": "x"}, MinAvailable: 2}
	plan, err := PlanRelocation(w, "drain", DrainBatch(w, "drain"))
	if err != nil {
		t.Fatal(err)
	}
	if plan.Feasible || len(plan.BlockedBy) != 1 || plan.BlockedBy[0] != "p" {
		t.Fatalf("joint budget must block the batch: %+v", plan)
	}
	if plan.Reason != "BudgetBlocked" {
		t.Fatalf("reason = %q, want BudgetBlocked", plan.Reason)
	}
}

func TestPlanRelocationReportsHardConditionBlocker(t *testing.T) {
	w := relocationWorld()
	// Pin every draining pod to nodes that are all cordoned.
	for _, uid := range []string{"p1", "p2"} {
		pod := w.Pods[uid]
		pod.NodeSelector = model.Selector{"pool": "sticky"}
		w.Pods[uid] = pod
	}
	for uid, n := range w.Nodes {
		if uid != "drain" {
			n.Labels = model.Selector{"pool": "sticky"}
			n.CordonVersion = 1
			w.Nodes[uid] = n
		}
	}
	plan, err := PlanRelocation(w, "drain", DrainBatch(w, "drain"))
	if err != nil {
		t.Fatal(err)
	}
	if plan.Feasible {
		t.Fatal("cordoned destinations cannot host replacements")
	}
	for _, a := range plan.Assignments {
		if a.NodeUID != "" || a.Reason != "NodeCordoned" {
			t.Fatalf("expected cordon blocker, got %+v", a)
		}
	}
}

func TestPlanRelocationAccountsForActiveNominationHold(t *testing.T) {
	w := relocationWorld()
	// A nomination reserves the only free slot on b1; the pair must spread out.
	b1 := w.Nodes["b1"]
	b1.Allocatable.Slots = 1
	w.Nodes["b1"] = b1
	w.Nominations["held"] = model.Nomination{
		ID: "held", PodUID: "held", NodeUID: "b1", State: model.NominationActive,
		Held:     model.Vector{CPU: 1900, Memory: 1 << 20, Slots: 1},
		Requests: model.Vector{CPU: 1900, Memory: 1 << 20, Slots: 1}, Victims: []string{"v"},
	}
	plan, err := PlanRelocation(w, "drain", DrainBatch(w, "drain"))
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Feasible {
		t.Fatalf("batch should route around the held node: %+v", plan.Assignments)
	}
	for _, a := range plan.Assignments {
		if a.NodeUID == "b1" {
			t.Fatalf("replacement claimed a nomination-held node: %+v", a)
		}
	}
}

func TestPlanRelocationUnknownDrain(t *testing.T) {
	w := relocationWorld()
	if _, err := PlanRelocation(w, "missing", nil); err != model.ErrNotFound {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestPlanRelocationEnforcesSpreadAcrossBatchClaims(t *testing.T) {
	w := model.Empty()
	group := model.Selector{"app": "x"}
	// The drain sits in zone-a. Its only usable destination is b1 in zone-b;
	// a1 stays an eligible spread domain but its single slot is taken by an
	// anchor, so no replacement can land there. Anchors balance the two zones.
	w.Nodes["drain"] = nodeRecord("drain", "zone-a", 2000, 8)
	a1 := nodeRecord("a1", "zone-a", 2000, 1)
	w.Nodes["a1"] = a1
	w.Nodes["b1"] = nodeRecord("b1", "zone-b", 2000, 8)
	w.Drains["drain"] = model.Drain{NodeUID: "drain", CordonVersion: 1, ResourceVersion: 1, Phase: model.DrainEvicting}
	for _, uid := range []string{"p1", "p2"} {
		w.Pods[uid] = model.PodSpec{UID: uid, Name: uid, Namespace: "ns",
			Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}, Labels: group,
			Spread: &model.SpreadRule{Selector: group, MaxSkew: 1}}
		w.Bindings[uid] = readyBinding(uid, "drain", 100)
	}
	for _, loc := range []struct{ pod, node string }{{"anchor-a", "a1"}, {"anchor-b", "b1"}} {
		w.Pods[loc.pod] = model.PodSpec{UID: loc.pod, Name: loc.pod, Namespace: "ns",
			Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}, Labels: group,
			Spread: &model.SpreadRule{Selector: group, MaxSkew: 1}}
		w.Bindings[loc.pod] = readyBinding(loc.pod, loc.node, 100)
	}
	plan, err := PlanRelocation(w, "drain", DrainBatch(w, "drain"))
	if err != nil {
		t.Fatal(err)
	}
	// p1 may move into zone-b at skew one; p2 must observe p1's batch claim,
	// see the joint skew exceed MaxSkew and block rather than double-land.
	if plan.Feasible {
		t.Fatalf("second pod must see the joint skew and block: %+v", plan.Assignments)
	}
	var blocked int
	for _, a := range plan.Assignments {
		if a.NodeUID == "" {
			blocked++
			if a.Reason != "SpreadViolation" && a.Reason != "InsufficientCapacity" {
				t.Fatalf("unexpected blocker %q: %+v", a.Reason, a)
			}
		}
	}
	if blocked != 1 {
		t.Fatalf("exactly one pod should block: %+v", plan.Assignments)
	}
}
