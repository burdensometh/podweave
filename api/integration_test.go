package api

import (
	"context"
	"errors"
	"testing"
	"time"

	"podweave/binding"
	"podweave/controller"
	"podweave/disruption"
	"podweave/inventory"
	"podweave/model"
	"podweave/state"
	"podweave/topology"
)

func openTest(t *testing.T, hooks controller.Hooks) *App {
	t.Helper()
	cfg := DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	app, err := Open(cfg, Options{Clock: controller.NewManualClock(time.Unix(10000, 0)), ControllerHooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	return app
}

func checkOK(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func putNode(t *testing.T, a *App, id, name string, cpu int64) state.Result {
	t.Helper()
	n := model.NodeRecord{UID: id, Name: name, Zone: "a", Ready: true, Allocatable: model.Vector{CPU: cpu, Memory: 512, Slots: 2}}
	result, err := a.Inventory.ApplyNode(context.Background(), "create-"+id, n)
	checkOK(t, err)
	return result
}

func putPod(t *testing.T, a *App, id string, cpu int64, priority int) {
	t.Helper()
	p := model.PodSpec{UID: id, Name: id, Namespace: "demo", Priority: priority, Requests: model.Vector{CPU: cpu, Memory: 128, Slots: 1}}
	_, err := a.Inventory.ApplyPod(context.Background(), "create-"+id, p)
	checkOK(t, err)
}

func snapshot(t *testing.T, a *App) model.World {
	t.Helper()
	w, err := a.Store.Snapshot()
	checkOK(t, err)
	return w
}

func steps(t *testing.T, a *App, n int) {
	t.Helper()
	for range n {
		_, err := a.Scheduler.Step(context.Background())
		checkOK(t, err)
	}
}

func TestCordonWinsPendingPlacement(t *testing.T) {
	planned, release := make(chan struct{}), make(chan struct{})
	app := openTest(t, controller.Hooks{BeforePlacement: func(model.Claim, topology.Plan) {
		close(planned)
		<-release
	}})
	node := putNode(t, app, "n", "worker", 500)
	putPod(t, app, "p", 100, 0)
	steps(t, app, 1)
	ctx := context.Background()
	run := make(chan error, 1)
	go func() { _, err := app.Scheduler.Step(ctx); run <- err }()
	select {
	case <-planned:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("fixture did not reach placement barrier")
	}
	_, err := app.Planner.StartDrain(ctx, "cordon", disruption.DrainRequest{NodeUID: "n", NodeVersion: node.Event.Version}, app.Scheduler.Clock.Now())
	close(release)
	checkOK(t, err)
	checkOK(t, <-run)
	w := snapshot(t, app)
	if len(w.Bindings) != 0 || w.Nodes["n"].CordonVersion == 0 {
		t.Fatalf("old plan bound: %+v", w.Bindings)
	}
}

func TestVictimReleaseProtectedBeforeNominationBinds(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	putNode(t, a, "n", "worker", 400)
	putPod(t, a, "low1", 200, 0)
	putPod(t, a, "low2", 200, 1)
	steps(t, a, 4)
	putPod(t, a, "high", 400, 9)
	steps(t, a, 2)
	w := snapshot(t, a)
	plan := w.Nominations["high"]
	if len(plan.Receipts) != 2 {
		t.Fatalf("plan %+v", plan)
	}
	confirm := func(index int) model.AgentEvent {
		r := w.Evictions[plan.Receipts[index]]
		return model.AgentEvent{PodUID: r.PodUID, NodeUID: r.NodeUID, BindingVersion: r.BindingVersion, EvictionID: r.ID, Terminated: true}
	}
	first := confirm(0)
	if _, err := a.Binder.Confirm(ctx, "early", first); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("early ACK: %v", err)
	}
	_, err := a.Planner.Dispatch(ctx, "dispatch-one", "n", first.EvictionID)
	checkOK(t, err)
	firstResult, err := a.Binder.Confirm(ctx, "ack-first", first)
	checkOK(t, err)
	repeat, err := a.Binder.Confirm(ctx, "ack-first", first)
	checkOK(t, err)
	if !repeat.Duplicate || repeat.Event.Version != firstResult.Event.Version {
		t.Fatalf("repeat ACK %+v", repeat)
	}
	putPod(t, a, "normal", 200, 0)
	steps(t, a, 2)
	mid := snapshot(t, a)
	cap, err := binding.CapacityView(mid, "n")
	checkOK(t, err)
	if cap.Reserved.CPU != 200 || cap.Used.CPU != 200 || cap.Free.CPU != 0 {
		t.Fatalf("capacity %+v", cap)
	}
	if _, bound := mid.Bindings["normal"]; bound {
		t.Fatal("ordinary bind stole held capacity")
	}
	last := confirm(1)
	_, err = a.Planner.Dispatch(ctx, "dispatch-two", "n", last.EvictionID)
	checkOK(t, err)
	_, err = a.Binder.Confirm(ctx, "ack-second", last)
	checkOK(t, err)
	steps(t, a, 1)
	w = snapshot(t, a)
	if w.Bindings["high"].NodeUID != "n" || w.Nominations["high"].State != model.NominationBound {
		t.Fatal("reservation never bound")
	}
	receipt, err := binding.ExplainEviction(w, last.EvictionID)
	checkOK(t, err)
	if !receipt.CapacityReleased || receipt.Dispatched == nil || receipt.Finished == nil {
		t.Fatal("missing terminal receipt")
	}
}

func TestRetiredNodeGenerationDoesNotOwnReplacement(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	old := putNode(t, a, "old", "worker", 200)
	putPod(t, a, "p", 100, 0)
	steps(t, a, 2)
	prior := snapshot(t, a).Bindings["p"]
	_, err := a.Inventory.Retire(ctx, "retire", inventory.RetireNode{UID: "old", ResourceVersion: old.Event.Version})
	checkOK(t, err)
	putNode(t, a, "new", "worker", 200)
	report := model.AgentEvent{PodUID: "p", NodeUID: "new", BindingVersion: prior.ResourceVersion, Ready: true}
	if _, err := a.Binder.Confirm(ctx, "wrong-owner", report); !errors.Is(err, model.ErrConflict) {
		t.Fatal(err)
	}
	report.NodeUID = "old"
	if _, err := a.Binder.Confirm(ctx, "late-ready", report); !errors.Is(err, model.ErrConflict) {
		t.Fatal(err)
	}
	report.Ready, report.Terminated = false, true
	_, err = a.Binder.Confirm(ctx, "valid-terminal", report)
	checkOK(t, err)
	w := snapshot(t, a)
	if !w.Pods["p"].Terminated || !w.Nodes["new"].Ready || !w.Nodes["old"].Retired {
		t.Fatal("retired UID changed new node")
	}
}

func TestDirectPlacementSupersedesPendingNomination(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.StateDirectory = dir
	app, err := Open(cfg, Options{Clock: controller.NewManualClock(time.Unix(10000, 0))})
	checkOK(t, err)
	t.Cleanup(func() { _ = app.Close() })
	ctx := context.Background()
	putNode(t, app, "n1", "worker-1", 400)
	putPod(t, app, "low1", 200, 0)
	putPod(t, app, "low2", 200, 1)
	steps(t, app, 4)
	putPod(t, app, "high", 400, 9)
	steps(t, app, 2)
	w := snapshot(t, app)
	n := w.Nominations["high"]
	if n.State != model.NominationActive || n.NodeUID != "n1" || len(n.Receipts) != 2 {
		t.Fatalf("nomination %+v", n)
	}
	dispatched, err := app.Planner.Dispatch(ctx, "dispatch-first", "n1", n.Receipts[0])
	checkOK(t, err)
	putNode(t, app, "n2", "worker-2", 400)
	before := snapshot(t, app)
	opID := controller.Operation("supersede", n.ID, before.Version)
	steps(t, app, 1)
	w = snapshot(t, app)
	direct := w.Bindings["high"]
	if direct.NodeUID != "n2" || direct.Operation != opID || len(w.Bindings) != 3 {
		t.Fatalf("superseded binding %+v of %+v", direct, w.Bindings)
	}
	event := w.Operations[opID].Event
	if event.Kind != "NominationSuperseded" || event.Subject != "high" || event.Version != direct.ResourceVersion {
		t.Fatalf("supersede event %+v", event)
	}
	released := w.Nominations["high"]
	if released.State != model.NominationSuperseded || released.Held != (model.Vector{}) ||
		released.ResourceVersion != event.Version || released.Reason != "DirectPlacement" {
		t.Fatalf("released reservation %+v", released)
	}
	withdrawn := w.Evictions[n.Receipts[0]]
	if withdrawn.State != model.EvictionWithdrawn || withdrawn.DispatchedVersion != dispatched.Event.Version ||
		withdrawn.FinishedVersion != event.Version || withdrawn.NominationID != n.ID {
		t.Fatalf("withdrawn receipt %+v", withdrawn)
	}
	revoked := w.Evictions[n.Receipts[1]]
	if revoked.State != model.EvictionCancelled || revoked.DispatchedVersion != 0 || revoked.FinishedVersion != event.Version {
		t.Fatalf("revoked receipt %+v", revoked)
	}
	if w.Queue["high"].State != model.Bound || w.Pods["low1"].Terminated || w.Pods["low2"].Terminated {
		t.Fatalf("queue or victims moved early: %+v", w.Queue["high"])
	}
	cap1, err := binding.CapacityView(w, "n1")
	checkOK(t, err)
	if cap1.Used.CPU != 400 || cap1.Reserved != (model.Vector{}) {
		t.Fatalf("old node accounting %+v", cap1)
	}
	// A late report for the withdrawn receipt settles only the old node's books.
	late := model.AgentEvent{PodUID: "low1", NodeUID: "n1", BindingVersion: w.Bindings["low1"].ResourceVersion, EvictionID: n.Receipts[0], Terminated: true}
	_, err = app.Binder.Confirm(ctx, "late-low1", late)
	checkOK(t, err)
	w = snapshot(t, app)
	if _, exists := w.Bindings["low1"]; exists || !w.Pods["low1"].Terminated || w.Queue["low1"].State != model.Finished {
		t.Fatalf("late report did not settle old node: %+v", w.Bindings)
	}
	settled := w.Evictions[n.Receipts[0]]
	if settled.State != model.EvictionWithdrawn || settled.FinishedVersion != withdrawn.FinishedVersion ||
		settled.DispatchedVersion != withdrawn.DispatchedVersion {
		t.Fatalf("late report moved terminal receipt %+v", settled)
	}
	if w.Bindings["high"].NodeUID != "n2" || len(w.Bindings) != 2 {
		t.Fatalf("superseded binding changed: %+v", w.Bindings)
	}
	// A report naming the revoked (never dispatched) receipt is rejected.
	stale := model.AgentEvent{PodUID: "low2", NodeUID: "n1", BindingVersion: w.Bindings["low2"].ResourceVersion, EvictionID: n.Receipts[1], Terminated: true}
	if _, err = app.Binder.Confirm(ctx, "stale-low2", stale); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("revoked receipt report: %v", err)
	}
	outcome, err := binding.ExplainEviction(w, n.Receipts[0])
	checkOK(t, err)
	if outcome.State != model.EvictionWithdrawn || outcome.Dispatched == nil || outcome.Finished == nil ||
		outcome.CapacityReleased || outcome.Initiator != n.ID {
		t.Fatalf("withdrawn receipt proof %+v", outcome)
	}
	// The new transaction kinds replay from the WAL.
	checkOK(t, app.Close())
	store, err := state.Open(dir, state.Options{})
	checkOK(t, err)
	defer store.Close()
	replayed, err := store.Snapshot()
	checkOK(t, err)
	if replayed.Version != w.Version || replayed.Bindings["high"].NodeUID != "n2" ||
		replayed.Nominations["high"].State != model.NominationSuperseded ||
		replayed.Evictions[n.Receipts[0]].State != model.EvictionWithdrawn {
		t.Fatalf("replay diverged at %d/%d", replayed.Version, w.Version)
	}
}

func TestSupersedeKeepsOriginalFitAndSpread(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	node := func(id, zone string, cpu int64) {
		t.Helper()
		n := model.NodeRecord{UID: id, Name: id, Zone: zone, Ready: true,
			Labels: model.Selector{"pin": id}, Allocatable: model.Vector{CPU: cpu, Memory: 512, Slots: 2}}
		_, err := a.Inventory.ApplyNode(ctx, "create-"+id, n)
		checkOK(t, err)
	}
	pod := func(id string, cpu int64, priority int, labels, pin model.Selector) {
		t.Helper()
		p := model.PodSpec{UID: id, Name: id, Namespace: "demo", Priority: priority,
			Requests: model.Vector{CPU: cpu, Memory: 128, Slots: 1}, Labels: labels, NodeSelector: pin}
		_, err := a.Inventory.ApplyPod(ctx, "create-"+id, p)
		checkOK(t, err)
	}
	node("n1", "zone-a", 400)
	node("n2", "zone-b", 500)
	pod("low1", 200, 0, nil, model.Selector{"pin": "n1"})
	pod("low2", 200, 1, nil, model.Selector{"pin": "n1"})
	pod("crit-1", 100, 5, model.Selector{"app": "critical"}, model.Selector{"pin": "n2"})
	steps(t, a, 6)
	high := model.PodSpec{UID: "high", Name: "high", Namespace: "demo", Priority: 9,
		Requests: model.Vector{CPU: 400, Memory: 128, Slots: 1},
		Labels:   model.Selector{"app": "critical"},
		Spread:   &model.SpreadRule{Selector: model.Selector{"app": "critical"}, MaxSkew: 1}}
	_, err := a.Inventory.ApplyPod(ctx, "create-high", high)
	checkOK(t, err)
	steps(t, a, 2)
	w := snapshot(t, a)
	n := w.Nominations["high"]
	if n.State != model.NominationActive || n.NodeUID != "n1" || len(n.Victims) != 2 {
		t.Fatalf("nomination %+v", n)
	}
	// n2 has spare capacity but fails the original spread rule, so nothing binds yet.
	steps(t, a, 1)
	w = snapshot(t, a)
	if _, bound := w.Bindings["high"]; bound || w.Nominations["high"].State != model.NominationActive {
		t.Fatalf("spread-violating node was used: %+v", w.Bindings)
	}
	node("n3", "zone-a", 400)
	steps(t, a, 1)
	w = snapshot(t, a)
	if w.Bindings["high"].NodeUID != "n3" || w.Nominations["high"].State != model.NominationSuperseded {
		t.Fatalf("feasible node did not supersede: %+v %+v", w.Bindings["high"], w.Nominations["high"])
	}
	for _, id := range n.Receipts {
		if r := w.Evictions[id]; r.State != model.EvictionCancelled || r.DispatchedVersion != 0 {
			t.Fatalf("undispatched receipt not revoked: %+v", r)
		}
	}
	for _, uid := range []string{"low1", "low2", "crit-1"} {
		if _, bound := w.Bindings[uid]; !bound || w.Pods[uid].Terminated {
			t.Fatalf("victim %s lost its binding", uid)
		}
	}
}
