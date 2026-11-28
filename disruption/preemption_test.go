package disruption

import (
	"cmp"
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"

	"podweave/binding"
	"podweave/inventory"
	"podweave/model"
	"podweave/queue"
	"podweave/state"
	"podweave/topology"
)

// exhaustivePlan is the reference preemption search: it assesses every victim
// prefix. Plan must return the same nodes, victim order, witnesses and
// tie-breaking on the same snapshot while assessing fewer prefixes.
func exhaustivePlan(w model.World, pod model.PodSpec) PreemptionPlan {
	view := topology.Domains(w, pod)
	population := Count(w)
	residents := make(map[string][]string)
	pending := make(map[string]bool)
	for _, e := range w.Evictions {
		if e.State == model.EvictionAccepted {
			pending[e.PodUID] = true
		}
	}
	for uid, b := range w.Bindings {
		if !pending[uid] && w.Pods[uid].Priority < pod.Priority {
			residents[b.NodeUID] = append(residents[b.NodeUID], uid)
		}
	}
	plan := PreemptionPlan{APIVersion: model.Version, Version: w.Version, PodUID: pod.UID, PodVersion: pod.ResourceVersion, Candidates: []Alternative{}, Reason: "NoPreemptionFit"}
	nodeIDs := make([]string, 0, len(view.NodeZones))
	for uid := range view.NodeZones {
		nodeIDs = append(nodeIDs, uid)
	}
	slices.Sort(nodeIDs)
	for _, uid := range nodeIDs {
		alt := Alternative{NodeUID: uid, NodeVersion: w.Nodes[uid].ResourceVersion, Reason: "NoEligibleVictim"}
		if _, busy := view.Holds[uid]; busy {
			alt.Reason = "NodeAlreadyReserved"
			plan.Candidates = append(plan.Candidates, alt)
			continue
		}
		choices := residents[uid]
		slices.SortFunc(choices, func(a, b string) int {
			if order := cmp.Compare(w.Pods[a].Priority, w.Pods[b].Priority); order != 0 {
				return order
			}
			return cmp.Compare(a, b)
		})
		hyp := view.Hypothetical(uid)
		for _, victim := range choices {
			if err := hyp.Remove(victim); err != nil {
				break
			}
			alt.Victims = append(alt.Victims, victim)
			alt.MaxPriority = w.Pods[victim].Priority
			plan.PrefixChecks++
			feasible := hyp.Assess(pod.UID)
			alt.Reason = feasible.Reason
			if !feasible.Feasible {
				continue
			}
			alt.Budgets, alt.BlockedBy = population.Evict(alt.Victims)
			alt.Domains = hyp.Evidence()
			if len(alt.BlockedBy) > 0 {
				alt.Reason = "BudgetBlocked"
				plan.Reason = alt.Reason
				break
			}
			alt.Reason = "PreemptionFits"
			if plan.Selected == nil || preemptionOrder(alt, *plan.Selected) < 0 {
				selected := alt
				plan.Selected = &selected
			}
			break
		}
		plan.Candidates = append(plan.Candidates, alt)
	}
	if plan.Selected != nil {
		plan.Reason = "PreemptionFits"
	}
	return plan
}

func assertSamePlan(t *testing.T, w model.World, pod model.PodSpec) (PreemptionPlan, PreemptionPlan) {
	t.Helper()
	fast, reference := Plan(w, pod), exhaustivePlan(w, pod)
	if !reflect.DeepEqual(fast.Candidates, reference.Candidates) {
		t.Fatalf("candidates differ\nfast:      %+v\nreference: %+v", fast.Candidates, reference.Candidates)
	}
	if !reflect.DeepEqual(fast.Selected, reference.Selected) {
		t.Fatalf("selection differs\nfast:      %+v\nreference: %+v", fast.Selected, reference.Selected)
	}
	if fast.Reason != reference.Reason {
		t.Fatalf("reason differs: fast %q reference %q", fast.Reason, reference.Reason)
	}
	if fast.PrefixChecks > reference.PrefixChecks {
		t.Fatalf("skipping infeasible prefixes increased checks: fast %d reference %d", fast.PrefixChecks, reference.PrefixChecks)
	}
	return fast, reference
}

func TestPlanSkipsObviouslyInfeasiblePrefixes(t *testing.T) {
	w := model.Empty()
	node := func(uid, zone string, cpu int64) {
		w.Nodes[uid] = model.NodeRecord{UID: uid, Name: uid, Zone: zone, Ready: true,
			Allocatable: model.Vector{CPU: cpu, Memory: 64 << 20, Slots: 8}}
	}
	resident := func(uid, node string, priority int, cpu int64, labels model.Selector) {
		w.Pods[uid] = model.PodSpec{UID: uid, Name: uid, Namespace: "t", Priority: priority, Labels: labels}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: node, Requests: model.Vector{CPU: cpu, Memory: 1 << 20, Slots: 1}, Ready: true}
	}
	node("n-blocked", "zb", 6000)
	node("n-empty", "za", 8000)
	node("n-full", "za", 4000)
	node("n-held", "zb", 8000)
	node("n-late", "za", 6000)
	resident("b1", "n-blocked", 1, 500, model.Selector{"app": "g"})
	resident("b2", "n-blocked", 1, 500, model.Selector{"app": "g"})
	for i, uid := range []string{"f1", "f2", "f3", "f4"} {
		resident(uid, "n-full", i+1, 1000, nil)
	}
	resident("m1", "n-late", 1, 1000, nil)
	resident("m2", "n-late", 2, 1000, nil)
	resident("m3", "n-late", 2, 1000, nil)
	resident("m4", "n-late", 2, 1000, nil)
	resident("m5", "n-late", 100, 1000, nil) // same priority as the preemptor: never a victim
	w.PDBs["pdb-g"] = model.PDB{UID: "pdb-g", Name: "g", Namespace: "t", ResourceVersion: 7,
		Selector: model.Selector{"app": "g"}, MinAvailable: 2}
	w.Nominations["other"] = model.Nomination{ID: "n1", PodUID: "other", NodeUID: "n-held",
		State: model.NominationActive, Held: model.Vector{CPU: 500}}
	preemptor := model.PodSpec{UID: "pre", Name: "pre", Namespace: "t", Priority: 100,
		Requests: model.Vector{CPU: 5000, Memory: 1 << 20, Slots: 1}}

	fast, reference := assertSamePlan(t, w, preemptor)
	if fast.PrefixChecks != 2 || reference.PrefixChecks != 9 {
		t.Fatalf("prefix checks: fast %d (want 2), reference %d (want 9)", fast.PrefixChecks, reference.PrefixChecks)
	}
	if fast.Selected == nil || fast.Selected.NodeUID != "n-late" {
		t.Fatalf("selected %+v", fast.Selected)
	}
	if want := []string{"m1", "m2", "m3", "m4"}; !slices.Equal(fast.Selected.Victims, want) {
		t.Fatalf("victim order %v, want %v", fast.Selected.Victims, want)
	}
	byNode := map[string]Alternative{}
	for _, alt := range fast.Candidates {
		byNode[alt.NodeUID] = alt
	}
	if alt := byNode["n-full"]; alt.Reason != topology.InsufficientCapacity || len(alt.Victims) != 4 || alt.MaxPriority != 4 {
		t.Fatalf("saturated node alternative %+v", alt)
	}
	if alt := byNode["n-blocked"]; alt.Reason != "BudgetBlocked" || !slices.Equal(alt.BlockedBy, []string{"pdb-g"}) ||
		len(alt.Budgets) != 1 || alt.Budgets[0].Version != 7 || alt.Budgets[0].New != 1 {
		t.Fatalf("budget witness alternative %+v", alt)
	}
	if alt := byNode["n-held"]; alt.Reason != "NodeAlreadyReserved" {
		t.Fatalf("held node alternative %+v", alt)
	}
	if alt := byNode["n-empty"]; alt.Reason != "NoEligibleVictim" {
		t.Fatalf("empty node alternative %+v", alt)
	}
}

func TestPlanMatchesExhaustivePrefixSearch(t *testing.T) {
	r := rand.New(rand.NewSource(13))
	for round := 0; round < 500; round++ {
		w, pod := randomWorld(r)
		assertSamePlan(t, w, pod)
	}
}

func randomWorld(r *rand.Rand) (model.World, model.PodSpec) {
	w := model.Empty()
	zones := []string{"z0", "z1", "z2"}[:1+r.Intn(3)]
	nodes := 1 + r.Intn(6)
	for i := 0; i < nodes; i++ {
		uid := fmt.Sprintf("n%d", i)
		node := model.NodeRecord{
			UID: uid, Name: uid, Ready: r.Intn(4) != 0, Zone: zones[r.Intn(len(zones))],
			ResourceVersion: uint64(1 + r.Intn(1000)),
			Allocatable:     model.Vector{CPU: int64(1+r.Intn(8)) * 1000, Memory: int64(1+r.Intn(8)) << 20, Slots: int64(1 + r.Intn(8))},
		}
		if r.Intn(5) == 0 {
			node.CordonVersion = node.ResourceVersion
		}
		if r.Intn(7) == 0 {
			node.Taints = []string{"dedicated=gpu"}
		}
		w.Nodes[uid] = node
		for j := 0; j < r.Intn(5); j++ {
			podUID := fmt.Sprintf("p%d-%d", i, j)
			labels := model.Selector{"app": map[bool]string{true: "a", false: "b"}[r.Intn(2) == 0]}
			if r.Intn(3) == 0 {
				labels["batch"] = "yes"
			}
			w.Pods[podUID] = model.PodSpec{
				UID: podUID, Name: podUID, Namespace: "t", ResourceVersion: uint64(1 + r.Intn(1000)),
				Priority: r.Intn(7), Labels: labels,
				Requests: model.Vector{CPU: int64(r.Intn(7)) * 500, Memory: int64(r.Intn(4)) << 20, Slots: 1},
			}
			w.Bindings[podUID] = model.Binding{PodUID: podUID, NodeUID: uid, Requests: w.Pods[podUID].Requests, Ready: r.Intn(4) != 0}
			if r.Intn(4) == 0 {
				w.Evictions["ev-"+podUID] = model.EvictionReceipt{ID: "ev-" + podUID, PodUID: podUID, NodeUID: uid, State: model.EvictionAccepted}
			}
		}
		if r.Intn(4) == 0 {
			w.Nominations[fmt.Sprintf("hold-%d", i)] = model.Nomination{
				ID: fmt.Sprintf("hold-%d", i), PodUID: "other", NodeUID: uid, State: model.NominationActive,
				Held: model.Vector{CPU: int64(r.Intn(3)) * 500, Memory: int64(r.Intn(3)) << 20, Slots: int64(r.Intn(2))},
			}
		}
	}
	for i := 0; i < r.Intn(4); i++ {
		selector := model.Selector{"app": map[bool]string{true: "a", false: "b"}[r.Intn(2) == 0]}
		if r.Intn(3) == 0 {
			selector["batch"] = "yes"
		}
		uid := fmt.Sprintf("pdb%d", i)
		w.PDBs[uid] = model.PDB{UID: uid, Name: uid, Namespace: "t", ResourceVersion: uint64(1 + r.Intn(1000)),
			Selector: selector, MinAvailable: r.Intn(3)}
	}
	preemptor := model.PodSpec{
		UID: "pre", Name: "pre", Namespace: "t", ResourceVersion: uint64(1 + r.Intn(1000)),
		Priority: 2 + r.Intn(6),
		Requests: model.Vector{CPU: int64(1+r.Intn(10)) * 500, Memory: int64(1+r.Intn(4)) << 20, Slots: 1},
	}
	if r.Intn(2) == 0 {
		preemptor.Spread = &model.SpreadRule{Selector: model.Selector{"app": "a"}, MaxSkew: 1 + r.Intn(2)}
	}
	if r.Intn(3) == 0 {
		preemptor.Tolerates = []string{"dedicated=gpu"}
	}
	return w, preemptor
}

func TestNominateHonorsPlannedWitnesses(t *testing.T) {
	ctx := context.Background()
	store, err := state.Open(t.TempDir(), state.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	inv := inventory.Inventory{Store: store}
	policy := queue.Policy{DefaultSlots: 4, Lease: time.Minute, Backoff: time.Second, MaxBackoff: time.Minute}
	q := queue.Queue{Store: store, Policy: policy}
	binder := binding.Binder{Store: store}
	now := time.Unix(10000, 0).UTC()
	put := func(op string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", op, err)
		}
	}
	_, err = inv.ApplyNode(ctx, "node-1", model.NodeRecord{UID: "n1", Name: "n1", Zone: "z", Ready: true,
		Allocatable: model.Vector{CPU: 3000, Memory: 64 << 20, Slots: 8}})
	put("node-1", err)
	_, err = inv.ApplyPDB(ctx, "pdb-main", model.PDB{UID: "main", Name: "main", Namespace: "t",
		Selector: model.Selector{"app": "victims"}, MinAvailable: 0})
	put("pdb-main", err)
	_, err = inv.ApplyPDB(ctx, "pdb-batch", model.PDB{UID: "batch", Name: "batch", Namespace: "t",
		Selector: model.Selector{"batch": "yes"}, MinAvailable: 0})
	put("pdb-batch", err)
	for _, uid := range []string{"v1", "v2"} {
		_, err = inv.ApplyPod(ctx, "pod-"+uid, model.PodSpec{UID: uid, Name: uid, Namespace: "t", Priority: 1,
			Requests: model.Vector{CPU: 1000, Memory: 1 << 20, Slots: 1},
			Labels:   model.Selector{"app": "victims", "batch": "yes"}})
		put("pod-"+uid, err)
		claim, _, err := q.ClaimNext(ctx, "claim-"+uid, "tester", now)
		put("claim-"+uid, err)
		w, err := store.Snapshot()
		put("snapshot-"+uid, err)
		placement := topology.Rank(w, w.Pods[uid])
		if placement.Selected == nil {
			t.Fatalf("victim %s has no feasible node", uid)
		}
		_, err = binder.TryBind(ctx, "bind-"+uid, claim, placement, now)
		put("bind-"+uid, err)
		w, err = store.Snapshot()
		put("snapshot-bound-"+uid, err)
		_, err = binder.Confirm(ctx, "ready-"+uid, model.AgentEvent{PodUID: uid, NodeUID: "n1",
			BindingVersion: w.Bindings[uid].ResourceVersion, Ready: true})
		put("ready-"+uid, err)
	}
	_, err = inv.ApplyPod(ctx, "pod-high", model.PodSpec{UID: "high", Name: "high", Namespace: "t", Priority: 100,
		Requests: model.Vector{CPU: 2500, Memory: 1 << 20, Slots: 1}})
	put("pod-high", err)
	claim, _, err := q.ClaimNext(ctx, "claim-high", "tester", now)
	put("claim-high", err)
	w, err := store.Snapshot()
	put("snapshot-high", err)
	planned := Plan(w, w.Pods["high"])
	if planned.Selected == nil || planned.Selected.NodeUID != "n1" || planned.PrefixChecks != 1 {
		t.Fatalf("planned %+v with %d checks", planned.Selected, planned.PrefixChecks)
	}
	if len(planned.Selected.Budgets) != 2 {
		t.Fatalf("planned budget witnesses %+v", planned.Selected.Budgets)
	}
	planner := Planner{Store: store, Policy: policy}
	if _, err := planner.Nominate(ctx, "nominate-high", claim, planned, now); err != nil {
		t.Fatalf("nominate against the same snapshot: %v", err)
	}
	w, err = store.Snapshot()
	put("snapshot-nominated", err)
	n := w.Nominations["high"]
	if n.State != model.NominationActive || !slices.Equal(n.Victims, planned.Selected.Victims) {
		t.Fatalf("nomination %+v vs planned victims %v", n, planned.Selected.Victims)
	}
	if w.Queue["high"].State != model.Nominated {
		t.Fatalf("queue entry %+v", w.Queue["high"])
	}
	if len(n.Receipts) != len(n.Victims) {
		t.Fatalf("receipts %v vs victims %v", n.Receipts, n.Victims)
	}
	for idx, id := range n.Receipts {
		receipt := w.Evictions[id]
		if receipt.State != model.EvictionAccepted || receipt.PodUID != n.Victims[idx] || receipt.NominationID != n.ID {
			t.Fatalf("receipt %+v", receipt)
		}
		if receipt.BindingVersion != w.Bindings[receipt.PodUID].ResourceVersion {
			t.Fatalf("receipt %+v not anchored to the planned binding", receipt)
		}
		if !reflect.DeepEqual(receipt.Budgets, planned.Selected.Budgets) {
			t.Fatalf("receipt budgets %+v vs planned witnesses %+v", receipt.Budgets, planned.Selected.Budgets)
		}
		for _, check := range receipt.Budgets {
			if check.Version != w.PDBs[check.UID].ResourceVersion {
				t.Fatalf("witness %+v not anchored to the same budget object", check)
			}
		}
	}
}
