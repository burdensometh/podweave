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
)

var restartTime = time.Unix(20000, 0)

// abortFixture drives a node into an active drain with one accepted,
// undispatched eviction and returns the drain generation and receipt id.
func abortFixture(t *testing.T, a *App) (uint64, string) {
	t.Helper()
	ctx := context.Background()
	putNode(t, a, "drain-node", "drainer", 400)
	putPod(t, a, "resident", 200, 0)
	steps(t, a, 2)
	node := snapshot(t, a).Nodes["drain-node"]
	_, err := a.Planner.StartDrain(ctx, "drain-1", disruption.DrainRequest{
		NodeUID: "drain-node", NodeVersion: node.ResourceVersion,
	}, a.Scheduler.Clock.Now())
	checkOK(t, err)
	steps(t, a, 1)
	w := snapshot(t, a)
	d := w.Drains["drain-node"]
	if d.Generation != 1 || len(d.Evictions) != 1 || d.Phase != model.DrainWaiting {
		t.Fatalf("unexpected active drain: %+v", d)
	}
	return d.Generation, d.Evictions[0]
}

func TestAbortWithdrawsUndispatchedEvictionAndReopensNode(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	generation, evictionID := abortFixture(t, a)
	result, err := a.Planner.AbortDrain(ctx, "abort-1", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	})
	checkOK(t, err)
	if result.Duplicate || result.Event.Kind != "DrainAborted" {
		t.Fatalf("abort event mismatch: %+v", result)
	}
	w := snapshot(t, a)
	node := w.Nodes["drain-node"]
	d := w.Drains["drain-node"]
	if node.CordonVersion != 0 || d.Phase != model.DrainAborted || d.Generation != generation ||
		d.AbortOperation != "abort-1" || d.AbortVersion != result.Event.Version {
		t.Fatalf("node did not reopen: node=%+v drain=%+v", node, d)
	}
	receipt := w.Evictions[evictionID]
	if receipt.State != model.EvictionCancelled || receipt.DispatchedVersion != 0 ||
		receipt.FinishedVersion != result.Event.Version {
		t.Fatalf("undispatched eviction not withdrawn: %+v", receipt)
	}
	if _, exists := w.Bindings["resident"]; !exists {
		t.Fatal("abort removed the surviving resident binding")
	}
	cap, err := binding.CapacityView(w, "drain-node")
	checkOK(t, err)
	if cap.Used.Slots != 1 || cap.Free.Slots != 1 {
		t.Fatalf("resident resource accounting changed: %+v", cap)
	}
}

func TestAbortIsGenerationFenced(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	generation, _ := abortFixture(t, a)
	if _, err := a.Planner.AbortDrain(ctx, "future", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation + 1,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("future generation abort: %v", err)
	}
	if _, err := a.Planner.AbortDrain(ctx, "old", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation - 1,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale generation abort: %v", err)
	}
	if _, err := a.Planner.AbortDrain(ctx, "missing-node", disruption.DrainAbortRequest{
		NodeUID: "ghost", Generation: generation,
	}); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("unknown node abort: %v", err)
	}
	if _, err := a.Planner.AbortDrain(ctx, "valid", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	}); err != nil {
		t.Fatalf("valid generation abort failed: %v", err)
	}
}

func TestDispatchedEvictionSurvivesAbortUntilTermination(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	generation, evictionID := abortFixture(t, a)
	_, err := a.Planner.Dispatch(ctx, "dispatch", "drain-node", evictionID)
	checkOK(t, err)
	if _, err := a.Planner.AbortDrain(ctx, "abort", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	}); err != nil {
		t.Fatal(err)
	}
	w := snapshot(t, a)
	receipt := w.Evictions[evictionID]
	if receipt.State != model.EvictionAccepted || receipt.DispatchedVersion == 0 {
		t.Fatalf("dispatched eviction must survive the abort: %+v", receipt)
	}
	if w.Nodes["drain-node"].CordonVersion != 0 || w.Drains["drain-node"].Phase != model.DrainAborted {
		t.Fatal("node must reopen even with dispatched work in flight")
	}
	report := model.AgentEvent{
		PodUID: receipt.PodUID, NodeUID: receipt.NodeUID, BindingVersion: receipt.BindingVersion,
		EvictionID: receipt.ID, Terminated: true,
	}
	if _, err := a.Binder.Confirm(ctx, "terminate", report); err != nil {
		t.Fatal(err)
	}
	w = snapshot(t, a)
	receipt = w.Evictions[evictionID]
	if receipt.State != model.EvictionTerminated || receipt.FinishedVersion == 0 {
		t.Fatalf("dispatched work never reached termination: %+v", receipt)
	}
	if _, exists := w.Bindings[receipt.PodUID]; exists {
		t.Fatal("termination did not release the binding")
	}
}

func TestRedrainOpensANewGenerationAndArchivesHistory(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	generation, _ := abortFixture(t, a)
	if _, err := a.Planner.AbortDrain(ctx, "abort", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	}); err != nil {
		t.Fatal(err)
	}
	node := snapshot(t, a).Nodes["drain-node"]
	if _, err := a.Planner.StartDrain(ctx, "drain-2", disruption.DrainRequest{
		NodeUID: "drain-node", NodeVersion: node.ResourceVersion,
	}, a.Scheduler.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	w := snapshot(t, a)
	current := w.Drains["drain-node"]
	history := w.DrainHistory["drain-node"]
	if current.Generation != 2 || current.Phase != model.DrainEvicting || current.CordonVersion == 0 {
		t.Fatalf("redrain did not open a new generation: %+v", current)
	}
	if len(history) != 1 || history[0].Generation != 1 || history[0].Phase != model.DrainAborted ||
		history[0].AbortOperation != "abort" {
		t.Fatalf("aborted generation not archived: %+v", history)
	}
	// A fresh abort request carrying the old generation cannot fence the new one.
	if _, err := a.Planner.AbortDrain(ctx, "abort-replay", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale generation affected the new drain: %v", err)
	}
	if got := snapshot(t, a).Drains["drain-node"].Phase; got != model.DrainEvicting {
		t.Fatalf("stale abort changed the new drain phase: %s", got)
	}
}

func TestReopenedNodeSchedulesAndRetainsResidentAccounting(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	generation, _ := abortFixture(t, a)
	if _, err := a.Planner.AbortDrain(ctx, "abort", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	}); err != nil {
		t.Fatal(err)
	}
	putPod(t, a, "incoming", 100, 0)
	steps(t, a, 2)
	w := snapshot(t, a)
	incoming, exists := w.Bindings["incoming"]
	if !exists || incoming.NodeUID != "drain-node" {
		t.Fatalf("reopened node did not accept new work: %+v", w.Bindings)
	}
	if _, exists := w.Bindings["resident"]; !exists {
		t.Fatal("resident binding lost after reopen")
	}
	cap, err := binding.CapacityView(w, "drain-node")
	checkOK(t, err)
	if cap.Used.Slots != 2 || cap.Free.Slots != 0 {
		t.Fatalf("resident and newcomer accounting wrong: %+v", cap)
	}
}

func TestAbortedGenerationSurvivesRestartAndCheckpoint(t *testing.T) {
	app := openTest(t, controller.Hooks{})
	ctx := context.Background()
	generation, evictionID := abortFixture(t, app)
	if _, err := app.Planner.AbortDrain(ctx, "abort", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	}); err != nil {
		t.Fatal(err)
	}
	dir := app.Config.StateDirectory
	checkOK(t, app.Close())

	cfg := DefaultConfig()
	cfg.StateDirectory = dir
	reopened, err := Open(cfg, Options{Clock: controller.NewManualClock(restartTime)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	w := snapshot(t, reopened)
	if w.Drains["drain-node"].Phase != model.DrainAborted || w.Nodes["drain-node"].CordonVersion != 0 {
		t.Fatalf("abort lost across restart: %+v", w.Drains["drain-node"])
	}
	if w.Evictions[evictionID].State != model.EvictionCancelled {
		t.Fatal("withdrawn eviction lost across restart")
	}
	if _, exists := w.Bindings["resident"]; !exists {
		t.Fatal("resident binding lost across restart")
	}
	checkOK(t, reopened.Store.Checkpoint())
	checkOK(t, reopened.Close())
	fromCheckpoint, err := Open(cfg, Options{Clock: controller.NewManualClock(restartTime)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fromCheckpoint.Close() })
	w = snapshot(t, fromCheckpoint)
	if w.Drains["drain-node"].Phase != model.DrainAborted || w.Nodes["drain-node"].CordonVersion != 0 {
		t.Fatalf("abort missing from checkpoint: %+v", w.Drains["drain-node"])
	}
	node := w.Nodes["drain-node"]
	_, err = fromCheckpoint.Planner.StartDrain(ctx, "drain-2", disruption.DrainRequest{
		NodeUID: node.UID, NodeVersion: node.ResourceVersion,
	}, fromCheckpoint.Scheduler.Clock.Now())
	checkOK(t, err)
	w = snapshot(t, fromCheckpoint)
	if w.Drains["drain-node"].Generation != 2 || len(w.DrainHistory["drain-node"]) != 1 {
		t.Fatalf("redrain after checkpointed abort failed: %+v", w.Drains["drain-node"])
	}
}

func TestCannotRetireNodeWhileDrainIsActive(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	generation, _ := abortFixture(t, a)
	node := snapshot(t, a).Nodes["drain-node"]
	if _, err := a.Inventory.Retire(ctx, "retire-early", inventory.RetireNode{
		UID: node.UID, ResourceVersion: node.ResourceVersion,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("retirement during active drain: %v", err)
	}
	if _, err := a.Planner.AbortDrain(ctx, "abort", disruption.DrainAbortRequest{
		NodeUID: "drain-node", Generation: generation,
	}); err != nil {
		t.Fatal(err)
	}
	node = snapshot(t, a).Nodes["drain-node"]
	if _, err := a.Inventory.Retire(ctx, "retire", inventory.RetireNode{
		UID: node.UID, ResourceVersion: node.ResourceVersion,
	}); err != nil {
		t.Fatalf("retirement after abort should succeed: %v", err)
	}
}
