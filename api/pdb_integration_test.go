package api

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"podweave/binding"
	"podweave/controller"
	"podweave/disruption"
	"podweave/model"
	"podweave/state"
)

func setUpNode(t *testing.T, a *App, n model.NodeRecord) state.Result {
	t.Helper()
	result, err := a.Inventory.ApplyNode(context.Background(), "node-"+n.UID, n)
	checkOK(t, err)
	return result
}

func setUpPod(t *testing.T, a *App, p model.PodSpec) state.Result {
	t.Helper()
	result, err := a.Inventory.ApplyPod(context.Background(), "pod-"+p.UID, p)
	checkOK(t, err)
	return result
}

func putBudget(t *testing.T, a *App, p model.PDB) uint64 {
	t.Helper()
	result, err := a.Inventory.ApplyPDB(context.Background(), fmt.Sprintf("pdb-%s-%d", p.UID, p.ResourceVersion), p)
	checkOK(t, err)
	return result.Event.Version
}

var readyOps int

func confirmReady(t *testing.T, a *App, podUID string) {
	t.Helper()
	w := snapshot(t, a)
	b, found := w.Bindings[podUID]
	if !found {
		t.Fatalf("pod %s is not bound", podUID)
	}
	readyOps++
	_, err := a.Binder.Confirm(context.Background(), fmt.Sprintf("ready-%s-%d", podUID, readyOps), model.AgentEvent{
		PodUID: podUID, NodeUID: b.NodeUID, BindingVersion: b.ResourceVersion, Ready: true, ExpectedReadyVersion: b.ReadyVersion,
	})
	checkOK(t, err)
}

func stepUntil(t *testing.T, a *App, limit int, done func(model.World) bool) model.World {
	t.Helper()
	for range limit {
		if w := snapshot(t, a); done(w) {
			return w
		}
		steps(t, a, 1)
	}
	w := snapshot(t, a)
	if !done(w) {
		t.Fatalf("scheduler did not converge: %+v", w.Queue)
	}
	return w
}

func victimPod(uid string, priority int, cpu int64) model.PodSpec {
	return model.PodSpec{UID: uid, Name: uid, Namespace: "demo", Priority: priority,
		Requests: model.Vector{CPU: cpu, Memory: 128, Slots: 1}, Labels: model.Selector{"app": "victims"}}
}

func budgetRowOf(t *testing.T, w model.World, uid string) model.BudgetCheck {
	t.Helper()
	for _, row := range disruption.Count(w).Current() {
		if row.UID == uid {
			return row
		}
	}
	t.Fatalf("budget %s missing from population", uid)
	return model.BudgetCheck{}
}

func TestPercentageBudgetRoundsUpThenAdmitsAfterRelaxation(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	setUpNode(t, a, model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true,
		Allocatable: model.Vector{CPU: 300, Memory: 1 << 20, Slots: 3}})
	for _, uid := range []string{"low-1", "low-2", "low-3"} {
		setUpPod(t, a, victimPod(uid, 0, 100))
	}
	stepUntil(t, a, 20, func(w model.World) bool { return len(w.Bindings) == 3 })
	for _, uid := range []string{"low-1", "low-2", "low-3"} {
		confirmReady(t, a, uid)
	}
	// 50% of three replicas rounds up to two, so evicting both victims that free
	// enough CPU would drop below the floor and must be rejected.
	version := putBudget(t, a, model.PDB{UID: "pct", Name: "pct", Namespace: "demo",
		Selector: model.Selector{"app": "victims"}, MinAvailablePercent: 50, ExpectedReplicas: 3})
	w := snapshot(t, a)
	if row := budgetRowOf(t, w, "pct"); row.MinAvailable != 2 || row.MinAvailablePercent != 50 || row.ExpectedReplicas != 3 || row.Version != version {
		t.Fatalf("current decision does not show the rounded floor and version: %+v", row)
	}
	setUpPod(t, a, model.PodSpec{UID: "high", Name: "high", Namespace: "demo", Priority: 100,
		Requests: model.Vector{CPU: 200, Memory: 128, Slots: 1}, Labels: model.Selector{"app": "critical"}})
	blocked := stepUntil(t, a, 20, func(w model.World) bool { return w.Queue["high"].State == model.Parked })
	if blocked.Queue["high"].Reason != "BudgetBlocked" || len(blocked.Evictions) != 0 {
		t.Fatalf("percentage floor should block before any eviction: %+v", blocked.Queue["high"])
	}
	// Lowering the percentage to 33% makes the floor one; only later decisions see
	// it, while the earlier rejection stays a historical fact.
	relaxed := putBudget(t, a, model.PDB{UID: "pct", Name: "pct", Namespace: "demo",
		Selector: model.Selector{"app": "victims"}, ResourceVersion: version, MinAvailablePercent: 33, ExpectedReplicas: 3})
	active := stepUntil(t, a, 20, func(w model.World) bool { return w.Nominations["high"].State == model.NominationActive })
	n := active.Nominations["high"]
	if len(n.Victims) != 2 || n.NodeUID != "n" {
		t.Fatalf("relaxed percentage should admit a two-victim preemption: %+v", n)
	}
	for _, id := range n.Receipts {
		proof, err := binding.ExplainEviction(active, id)
		checkOK(t, err)
		if len(proof.Budgets) != 1 {
			t.Fatalf("receipt %s lost its budget proof", id)
		}
		row := proof.Budgets[0]
		if row.Floor != 1 || row.MinAvailablePercent != 33 || row.ExpectedReplicas != 3 || row.ResourceVersion != relaxed {
			t.Fatalf("receipt %s did not freeze the approval-time percentage: %+v", id, row)
		}
		if proof.Budgets[0].Projected < row.Floor {
			t.Fatalf("receipt %s projects below its floor", id)
		}
	}
	if row := budgetRowOf(t, active, "pct"); row.MinAvailable != 1 || row.MinAvailablePercent != 33 || row.Version != relaxed {
		t.Fatalf("new decision did not reround from the updated budget: %+v", row)
	}
}

func TestDispatchedEvictionHoldsBudgetAcrossRestartAndReturnsOnce(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.StateDirectory = dir
	clock := controller.NewManualClock(time.Unix(10000, 0))
	open := func() *App {
		app, err := Open(cfg, Options{Clock: clock})
		checkOK(t, err)
		return app
	}
	a := open()
	ctx := context.Background()
	setUpNode(t, a, model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true,
		Allocatable: model.Vector{CPU: 400, Memory: 1 << 20, Slots: 2}})
	setUpPod(t, a, victimPod("low-1", 0, 100))
	setUpPod(t, a, victimPod("low-2", 0, 100))
	stepUntil(t, a, 20, func(w model.World) bool { return len(w.Bindings) == 2 })
	confirmReady(t, a, "low-1")
	confirmReady(t, a, "low-2")
	putBudget(t, a, model.PDB{UID: "pct", Name: "pct", Namespace: "demo",
		Selector: model.Selector{"app": "victims"}, MinAvailablePercent: 50, ExpectedReplicas: 2})
	w := snapshot(t, a)
	nodeVersion := w.Nodes["n"].ResourceVersion
	_, err := a.Planner.StartDrain(ctx, "drain-start", disruption.DrainRequest{NodeUID: "n", NodeVersion: nodeVersion}, clock.Now())
	checkOK(t, err)
	first := stepUntil(t, a, 20, func(w model.World) bool { return len(w.Drains["n"].Evictions) == 1 })
	firstID := first.Drains["n"].Evictions[0]
	if _, err := a.Planner.Dispatch(ctx, "dispatch-first", "n", firstID); err != nil {
		t.Fatal(err)
	}
	dispatched := snapshot(t, a)
	if dispatched.Evictions[firstID].DispatchedVersion == 0 {
		t.Fatal("fixture did not dispatch the first eviction")
	}
	if row := budgetRowOf(t, dispatched, "pct"); row.Ready != 2 || row.Held != 1 {
		t.Fatalf("dispatched-but-unterminated eviction should still hold budget: %+v", row)
	}
	// Restart the controller before the victim confirms termination.
	checkOK(t, a.Close())
	a = open()
	defer func() { checkOK(t, a.Close()) }()
	reopened := snapshot(t, a)
	if reopened.Evictions[firstID].State != model.EvictionAccepted || reopened.Evictions[firstID].DispatchedVersion == 0 {
		t.Fatalf("restart lost the dispatched eviction: %+v", reopened.Evictions[firstID])
	}
	if row := budgetRowOf(t, reopened, "pct"); row.Ready != 2 || row.Held != 1 {
		t.Fatalf("restart released budget held by a dispatched eviction: %+v", row)
	}
	// The still-held unit blocks the next eviction even though the drained node
	// has only the other resident left to offer.
	if _, err := a.Planner.AdvanceDrain(ctx, "drain-advance", "n", reopened.Version); err != nil && !errors.Is(err, model.ErrNoChange) {
		t.Fatalf("advance drain: %v", err)
	}
	blockedDrain := snapshot(t, a)
	if blockedDrain.Drains["n"].Phase != model.DrainBlocked || len(blockedDrain.Drains["n"].Evictions) != 1 ||
		len(blockedDrain.Drains["n"].BlockedBy) != 1 || blockedDrain.Drains["n"].BlockedBy[0] != "pct" {
		t.Fatalf("pending eviction did not keep consuming the budget: %+v", blockedDrain.Drains["n"])
	}
	// Terminating the victim returns the held unit exactly once.
	report := model.AgentEvent{PodUID: "low-1", NodeUID: "n", BindingVersion: reopened.Evictions[firstID].BindingVersion,
		EvictionID: firstID, Terminated: true}
	_, err = a.Binder.Confirm(ctx, "terminate-first", report)
	checkOK(t, err)
	settled := snapshot(t, a)
	if row := budgetRowOf(t, settled, "pct"); row.Held != 0 || row.Ready != 1 {
		t.Fatalf("termination did not return the held unit exactly once: %+v", row)
	}
	repeat, err := a.Binder.Confirm(ctx, "terminate-first", report)
	checkOK(t, err)
	if !repeat.Duplicate {
		t.Fatalf("repeated termination should resolve to the original operation: %+v", repeat)
	}
	if row := budgetRowOf(t, snapshot(t, a), "pct"); row.Held != 0 || row.Ready != 1 {
		t.Fatalf("repeated termination returned the budget twice: %+v", row)
	}
}
