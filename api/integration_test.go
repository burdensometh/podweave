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

func rackNodes(t *testing.T, a *App) {
	t.Helper()
	racks := map[string]string{"n1": "r1", "n2": "r1", "n3": "r2"}
	for _, uid := range []string{"n1", "n2", "n3"} {
		n := model.NodeRecord{UID: uid, Name: uid, Zone: "z", Rack: racks[uid], Ready: true,
			Allocatable: model.Vector{CPU: 2000, Memory: 512, Slots: 2}}
		if _, err := a.Inventory.ApplyNode(context.Background(), "create-"+uid, n); err != nil {
			t.Fatal(err)
		}
	}
}

func spreadApp(t *testing.T, a *App, id string, rule *model.RackRule) {
	t.Helper()
	p := model.PodSpec{UID: id, Name: id, Namespace: "demo", Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1},
		Labels: model.Selector{"app": "x"}, Spread: &model.SpreadRule{Selector: model.Selector{"app": "x"}, MaxSkew: 1, Rack: rule}}
	if _, err := a.Inventory.ApplyPod(context.Background(), "create-"+id, p); err != nil {
		t.Fatal(err)
	}
}

func bindSneak(t *testing.T, a *App, now time.Time) {
	t.Helper()
	ctx := context.Background()
	sneak := model.PodSpec{UID: "sneak", Name: "sneak", Namespace: "demo",
		Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}, Labels: model.Selector{"app": "x"}}
	if _, err := a.Inventory.ApplyPod(ctx, "create-sneak", sneak); err != nil {
		t.Fatal(err)
	}
	claim, _, err := a.Queue.ClaimNext(ctx, "claim-sneak", "tester", now)
	checkOK(t, err)
	w := snapshot(t, a)
	plan := topology.Rank(w, w.Pods["sneak"])
	if _, err := a.Binder.TryBind(ctx, "bind-sneak", claim, plan, now); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, a).Bindings["sneak"].NodeUID; got != "n1" {
		t.Fatalf("sneak bound to %s", got)
	}
}

func rankedPlan(t *testing.T, a *App, uid string) topology.Plan {
	t.Helper()
	w := snapshot(t, a)
	return topology.Rank(w, w.Pods[uid])
}

func TestRackWaterLevelChangeInvalidatesPendingPlan(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	now := a.Scheduler.Clock.Now()
	rackNodes(t, a)
	spreadApp(t, a, "p", &model.RackRule{MaxSkew: 1})
	claim, _, err := a.Queue.ClaimNext(ctx, "claim-p", "tester", now)
	checkOK(t, err)
	plan := rankedPlan(t, a, "p")
	if plan.Selected == nil || plan.Selected.NodeUID != "n1" {
		t.Fatalf("initial plan %+v", plan.Selected)
	}
	// Rack r1 gains a matching resident after the plan was made.
	bindSneak(t, a, now)
	if _, err := a.Binder.TryBind(ctx, "bind-p", claim, plan, now); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale plan bound: %v", err)
	}
	w := snapshot(t, a)
	if _, bound := w.Bindings["p"]; bound {
		t.Fatal("old plan decided binding")
	}
	// The in-transaction re-check rejects the stale selection even when the
	// plan carries the current fence version.
	stale := plan
	stale.Version = w.Version
	if _, err := a.Binder.TryBind(ctx, "bind-p-stale", claim, stale, now); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale selection committed: %v", err)
	}
	// Re-planning at the new water levels moves the pod to the other rack.
	replan := rankedPlan(t, a, "p")
	if replan.Selected == nil || replan.Selected.NodeUID != "n3" {
		t.Fatalf("replan %+v", replan.Selected)
	}
	if _, err := a.Binder.TryBind(ctx, "bind-p-fresh", claim, replan, now); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, a).Bindings["p"].NodeUID; got != "n3" {
		t.Fatalf("p bound to %s", got)
	}
}

func TestLegacySpreadPodKeepsOriginalBinding(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	now := a.Scheduler.Clock.Now()
	rackNodes(t, a)
	spreadApp(t, a, "p", nil)
	claim, _, err := a.Queue.ClaimNext(ctx, "claim-p", "tester", now)
	checkOK(t, err)
	bindSneak(t, a, now)
	// Without a rack rule the water-level change is invisible: the fresh plan
	// still packs onto n1 and binds there.
	plan := rankedPlan(t, a, "p")
	if plan.Selected == nil || plan.Selected.NodeUID != "n1" || plan.Racks != nil {
		t.Fatalf("legacy plan %+v", plan.Selected)
	}
	if _, err := a.Binder.TryBind(ctx, "bind-p", claim, plan, now); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, a).Bindings["p"].NodeUID; got != "n1" {
		t.Fatalf("legacy p bound to %s", got)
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
