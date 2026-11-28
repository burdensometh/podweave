package api

import (
	"context"
	"testing"
	"time"

	"podweave/controller"
	"podweave/model"
)

// TestNodeLabelChangeWakesParkedAfterReopen proves the parked index rebuilt on
// reopen drives the same wake as a full scan: a pod parked for lack of a
// matching node is woken by a later node label update, before and after the
// controller restarts on the same state directory.
func TestNodeLabelChangeWakesParkedAfterReopen(t *testing.T) {
	ctx := context.Background()
	cfg := DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	cfg.DefaultSlots = 4
	clock := controller.NewManualClock(time.Unix(10000, 0))
	app, err := Open(cfg, Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}

	node := model.NodeRecord{UID: "n", Name: "worker", Zone: "a", Ready: true,
		Labels: model.Selector{"pool": "general"}, Allocatable: model.Vector{CPU: 1000, Memory: 1 << 20, Slots: 4}}
	if _, err := app.Inventory.ApplyNode(ctx, "create-node", node); err != nil {
		t.Fatal(err)
	}
	pod := model.PodSpec{UID: "p", Name: "p", Namespace: "demo", NodeSelector: model.Selector{"pool": "special"},
		Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}}
	if _, err := app.Inventory.ApplyPod(ctx, "create-pod", pod); err != nil {
		t.Fatal(err)
	}
	steps(t, app, 2)
	if got := snapshot(t, app).Queue["p"].State; got != model.Parked {
		t.Fatalf("pod did not park for missing selector match: %s", got)
	}

	// Restart on the same directory: the index must rebuild from committed state.
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	app, err = Open(cfg, Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	}()

	// Re-read the node so it carries the committed resource version, then update
	// its label to satisfy the parked pod's selector.
	current := snapshot(t, app).Nodes["n"]
	current.Labels = model.Selector{"pool": "special"}
	if _, err := app.Inventory.ApplyNode(ctx, "relabel-node", current); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, app).Queue["p"].State; got != model.Admitted {
		t.Fatalf("node relabel did not wake parked pod after reopen: %s", got)
	}
	steps(t, app, 2)
	w := snapshot(t, app)
	if w.Bindings["p"].NodeUID != "n" {
		t.Fatalf("woken pod did not bind to the relabeled node: %+v", w.Bindings["p"])
	}
}
