package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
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

func putNodeFull(t *testing.T, a *App, op string, n model.NodeRecord) state.Result {
	t.Helper()
	result, err := a.Inventory.ApplyNode(context.Background(), op, n)
	checkOK(t, err)
	return result
}

func putPodFull(t *testing.T, a *App, p model.PodSpec) {
	t.Helper()
	_, err := a.Inventory.ApplyPod(context.Background(), "create-"+p.UID, p)
	checkOK(t, err)
}

func drainFixture(t *testing.T, a *App, dstSlots int64) {
	t.Helper()
	// The drain node is roomy so both pods bind there first; the destination
	// starts full so none of the initial placements land on it.
	putNodeFull(t, a, "create-drain", model.NodeRecord{UID: "drain", Name: "drain", Zone: "z1", Ready: true,
		Allocatable: model.Vector{CPU: 1000, Memory: 512, Slots: 8}})
	putNodeFull(t, a, "create-dst", model.NodeRecord{UID: "dst", Name: "dst", Zone: "z2", Ready: true,
		Allocatable: model.Vector{CPU: 200, Memory: 512, Slots: 2}})
	putPodFull(t, a, model.PodSpec{UID: "filler1", Name: "filler1", Namespace: "demo",
		Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}})
	putPodFull(t, a, model.PodSpec{UID: "filler2", Name: "filler2", Namespace: "demo",
		Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}})
	for _, uid := range []string{"d1", "d2"} {
		putPodFull(t, a, model.PodSpec{UID: uid, Name: uid, Namespace: "demo",
			Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}})
	}
	steps(t, a, 8)
	// Resize the destination after the fillers occupy it, leaving exactly
	// dstSlots free slots (and matching CPU) for the draining batch.
	w := snapshot(t, a)
	if len(w.Bindings) != 4 || w.Bindings["d1"].NodeUID != "drain" || w.Bindings["d2"].NodeUID != "drain" {
		t.Fatalf("fixture did not pin both draining pods to drain: %+v", w.Bindings)
	}
	dst := w.Nodes["dst"]
	dst.Allocatable = model.Vector{CPU: 200 + dstSlots*100, Memory: 512, Slots: 2 + dstSlots}
	putNodeFull(t, a, "resize-dst", dst)
	drain := snapshot(t, a).Nodes["drain"]
	_, err := a.Planner.StartDrain(context.Background(), "cordon", disruption.DrainRequest{
		NodeUID: "drain", NodeVersion: drain.ResourceVersion,
	}, a.Scheduler.Clock.Now())
	checkOK(t, err)
}

func TestRelocationPrecheckIsReadOnlyAndJoint(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	drainFixture(t, a, 2)

	req := httptest.NewRequest(http.MethodGet, "/v1/drains/drain/relocation", nil)
	rec := httptest.NewRecorder()
	a.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("precheck status = %d body %s", rec.Code, rec.Body.String())
	}
	var plan disruption.RelocationPlan
	checkOK(t, json.Unmarshal(rec.Body.Bytes(), &plan))
	if !plan.Feasible || plan.BatchSize != 2 || plan.DrainNode != "drain" {
		t.Fatalf("unexpected precheck: %+v", plan)
	}
	if len(snapshot(t, a).Evictions) != 0 {
		t.Fatal("read-only precheck must not create evictions")
	}
}

func TestDrainBatchWaitsWithoutNewEvictionWhenLandingDisappears(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	// The only destination has a single free slot for two draining residents.
	drainFixture(t, a, 1)

	// The joint batch cannot fit two pods on one slot: the whole batch waits
	// and no eviction is admitted.
	_, err := a.Planner.AdvanceDrain(ctx, "advance-1", "drain", snapshot(t, a).Version)
	checkOK(t, err)
	w := snapshot(t, a)
	if len(w.Evictions) != 0 {
		t.Fatalf("batch admitted an eviction without a landing for everyone: %+v", w.Evictions)
	}
	if w.Drains["drain"].Phase != model.DrainWaiting {
		t.Fatalf("drain should wait for capacity, phase = %s", w.Drains["drain"].Phase)
	}

	// Add the missing capacity: the latest-world plan now fits and the head
	// eviction is admitted on the next advancement.
	dst := w.Nodes["dst"]
	dst.Allocatable.Slots++
	dst.Allocatable.CPU += 100
	putNodeFull(t, a, "grow-dst", dst)
	_, err = a.Planner.AdvanceDrain(ctx, "advance-2", "drain", snapshot(t, a).Version)
	checkOK(t, err)
	if len(snapshot(t, a).Evictions) != 1 {
		t.Fatal("admission did not use the freshly valid plan")
	}
}
