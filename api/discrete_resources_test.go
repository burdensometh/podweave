package api

import (
	"context"
	"errors"
	"testing"
	"time"

	"podweave/controller"
	"podweave/model"
)

func openGPUApp(t *testing.T) *App {
	t.Helper()
	cfg := DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	cfg.Resources = []string{model.ResourceCPU, model.ResourceMemory, model.ResourceSlots, "gpu"}
	app, err := Open(cfg, Options{Clock: controller.NewManualClock(time.Unix(10000, 0))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	return app
}

func gpuNode(t *testing.T, app *App, uid string, cpu, gpu int64) {
	t.Helper()
	n := model.NodeRecord{UID: uid, Name: uid, Zone: "a", Ready: true,
		Allocatable: model.Res(model.ResourceCPU, cpu, model.ResourceMemory, 4096, model.ResourceSlots, 8, "gpu", gpu)}
	if _, err := app.Inventory.ApplyNode(context.Background(), "node-"+uid, n); err != nil {
		t.Fatal(err)
	}
}

func gpuPod(uid string, cpu, gpu int64, priority int) model.PodSpec {
	return model.PodSpec{UID: uid, Name: uid, Namespace: "demo", Priority: priority,
		Requests: model.Res(model.ResourceCPU, cpu, model.ResourceMemory, 128, model.ResourceSlots, 1, "gpu", gpu)}
}

// A pod needing a GPU must not land on a GPU-less node even when that node has
// abundant CPU. The dimensions are judged independently.
func TestGPUShortageCannotUseSpareCPU(t *testing.T) {
	app := openGPUApp(t)
	ctx := context.Background()
	gpuNode(t, app, "plain", 100000, 0)
	gpuNode(t, app, "accel", 100, 1)
	if _, err := app.Inventory.ApplyPod(ctx, "pod-gpu", gpuPod("gpu-work", 10, 1, 0)); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := app.Scheduler.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	w := snapshot(t, app)
	b, bound := w.Bindings["gpu-work"]
	if !bound {
		t.Fatalf("GPU pod was not placed: queue=%+v", w.Queue["gpu-work"])
	}
	if b.NodeUID != "accel" {
		t.Fatalf("GPU pod scheduled on %s, want accel", b.NodeUID)
	}
}

// When the GPU node is full, a higher priority GPU pod must preempt lower
// priority residents; the reservation fills dimension by dimension as victims
// terminate, and the final bind never borrows another dimension.
func TestGPUDimensionPreemptionAndFulfillment(t *testing.T) {
	app := openGPUApp(t)
	ctx := context.Background()
	gpuNode(t, app, "accel", 40, 1)
	// One resident takes the only GPU and most of the CPU.
	if _, err := app.Inventory.ApplyPod(ctx, "pod-low", gpuPod("low", 30, 1, 0)); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := app.Scheduler.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, bound := snapshot(t, app).Bindings["low"]; !bound {
		t.Fatal("low pod did not bind")
	}
	// High pod needs the GPU and more CPU than remains; no direct fit.
	if _, err := app.Inventory.ApplyPod(ctx, "pod-high", gpuPod("high", 40, 1, 10)); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if _, err := app.Scheduler.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	w := snapshot(t, app)
	n, active := w.Nominations["high"]
	if !active || n.State != model.NominationActive || len(n.Receipts) != 1 {
		t.Fatalf("expected an active GPU nomination, got %+v queue=%+v", w.Nominations["high"], w.Queue["high"])
	}
	// The GPU dimension is not held yet: the victim still occupies it. The
	// already-free CPU/memory/slot capacity is held dimension by dimension.
	if n.Held.Get("gpu") != 0 {
		t.Fatalf("GPU must not be held before the victim terminates: held=%+v", n.Held)
	}
	if n.Held.Get(model.ResourceCPU) != 10 || n.Held.Get(model.ResourceSlots) != 1 {
		t.Fatalf("spare legacy dimensions should already be held: held=%+v", n.Held)
	}
	if n.Held.Fits(n.Requests) {
		t.Fatal("reservation must be incomplete while the GPU is held by the victim")
	}
	// A plain CPU-only pod must not consume the nomination's pending capacity.
	if _, err := app.Inventory.ApplyPod(ctx, "pod-cpu-only", gpuPod("plain", 1, 0, 0)); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := app.Scheduler.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mid := snapshot(t, app)
	if _, stolen := mid.Bindings["plain"]; stolen {
		t.Fatal("ordinary pod stole capacity reserved for the GPU nomination")
	}
	// Dispatch and terminate the victim; capacity returns per dimension.
	receipt := n.Receipts[0]
	if _, err := app.Planner.Dispatch(ctx, "dispatch", "accel", receipt); err != nil {
		t.Fatal(err)
	}
	ev := mid.Evictions[receipt]
	if _, err := app.Binder.Confirm(ctx, "ack", model.AgentEvent{
		PodUID: ev.PodUID, NodeUID: ev.NodeUID, BindingVersion: ev.BindingVersion,
		EvictionID: ev.ID, Terminated: true,
	}); err != nil {
		t.Fatal(err)
	}
	for range 6 {
		if _, err := app.Scheduler.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	final := snapshot(t, app)
	b, ok := final.Bindings["high"]
	if !ok || b.NodeUID != "accel" {
		t.Fatalf("GPU nomination never fulfilled: %+v", final.Bindings)
	}
	if final.Nominations["high"].State != model.NominationBound {
		t.Fatal("nomination not marked bound")
	}
	if !b.Requests.Equal(gpuPod("high", 40, 1, 10).Requests) {
		t.Fatalf("bound requests lost the GPU dimension: %+v", b.Requests)
	}
}

// Writes carrying dimensions absent from the deployment configuration are
// rejected at the boundary rather than silently persisted.
func TestUnknownResourceDimensionRejected(t *testing.T) {
	app := openGPUApp(t)
	ctx := context.Background()
	n := model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true,
		Allocatable: model.Res(model.ResourceCPU, 10, "fpga", 1)}
	if _, err := app.Inventory.ApplyNode(ctx, "bad-node", n); !errors.Is(err, model.ErrInvalid) {
		t.Fatalf("unknown node dimension returned %v", err)
	}
	p := model.PodSpec{UID: "p", Name: "p", Namespace: "demo",
		Requests: model.Res(model.ResourceCPU, 1, model.ResourceSlots, 1, "fpga", 1)}
	if _, err := app.Inventory.ApplyPod(ctx, "bad-pod", p); !errors.Is(err, model.ErrInvalid) {
		t.Fatalf("unknown pod dimension returned %v", err)
	}
}
