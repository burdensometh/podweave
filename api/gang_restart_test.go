package api

import (
	"context"
	"testing"
	"time"

	"podweave/controller"
	"podweave/model"
)

// TestGangSurvivesRestartWithOnePublication binds a group, reopens the
// controller over the same state directory, and confirms the group is still
// published exactly once with no duplicate bindings.
func TestGangSurvivesRestartWithOnePublication(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.StateDirectory = dir
	clock := controller.NewManualClock(time.Unix(10000, 0))
	open := func() *App {
		app, err := Open(cfg, Options{Clock: clock})
		if err != nil {
			t.Fatal(err)
		}
		return app
	}
	ctx := context.Background()
	first := open()
	n := model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true, Allocatable: model.Vector{CPU: 400, Memory: 512, Slots: 2}}
	if _, err := first.Inventory.ApplyNode(ctx, "node", n); err != nil {
		t.Fatal(err)
	}
	gang := &model.GangRef{Name: "web", Size: 2}
	for _, uid := range []string{"web-a", "web-b"} {
		p := model.PodSpec{UID: uid, Name: uid, Namespace: "demo", Priority: 5,
			Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}, Gang: gang}
		if _, err := first.Inventory.ApplyPod(ctx, "create-"+uid, p); err != nil {
			t.Fatal(err)
		}
	}
	steps(t, first, 6)
	before, err := first.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if boundCount(before, []string{"web-a", "web-b"}) != 2 {
		t.Fatalf("group did not bind before restart: %+v", before.Bindings)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := open()
	defer second.Close()
	after, err := second.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(after.Bindings) != len(before.Bindings) {
		t.Fatalf("restart changed binding count: %d -> %d", len(before.Bindings), len(after.Bindings))
	}
	for uid, b := range before.Bindings {
		if after.Bindings[uid] != b {
			t.Fatalf("restart altered binding %s", uid)
		}
	}
	// Replaying the same operations after restart still yields one publication.
	steps(t, second, 4)
	final, err := second.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if len(final.Bindings) != 2 {
		t.Fatalf("redelivery duplicated group bindings: %+v", final.Bindings)
	}
}
