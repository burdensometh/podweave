package binding_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"podweave/api"
	"podweave/controller"
	"podweave/model"
	"podweave/topology"
)

// setup returns an app with one 400-CPU node and a two-member, 100-CPU gang
// already claimed through the queue, plus the claim and a feasible plan.
func setup(t *testing.T) (*api.App, model.GangClaim, topology.GangPlan) {
	t.Helper()
	cfg := api.DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	clock := controller.NewManualClock(time.Unix(1000, 0))
	app, err := api.Open(cfg, api.Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	ctx := context.Background()
	if _, err := app.Inventory.ApplyNode(ctx, "node", model.NodeRecord{
		UID: "n", Name: "n", Zone: "a", Ready: true, Allocatable: model.Vector{CPU: 400, Memory: 512, Slots: 2},
	}); err != nil {
		t.Fatal(err)
	}
	gang := &model.GangRef{Name: "web", Size: 2}
	for _, uid := range []string{"web-a", "web-b"} {
		if _, err := app.Inventory.ApplyPod(ctx, "create-"+uid, model.PodSpec{
			UID: uid, Name: uid, Namespace: "demo", Priority: 5,
			Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}, Gang: gang,
		}); err != nil {
			t.Fatal(err)
		}
	}
	unit, _, err := app.Queue.ClaimUnit(ctx, "claim", "leader", clock.Now())
	if err != nil || !unit.IsGang() {
		t.Fatalf("claim %+v %v", unit, err)
	}
	w, err := app.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	group, ok := model.LiveGang(w, unit.Gang.Key)
	if !ok {
		t.Fatal("group missing")
	}
	return app, unit.Gang, topology.RankGang(w, group)
}

func TestGangBindRejectsWhenSlotConsumedAfterPlan(t *testing.T) {
	app, claim, plan := setup(t)
	if !plan.Feasible {
		t.Fatalf("plan unexpectedly infeasible: %+v", plan)
	}
	// A rival singleton binds 300 CPU on the node between plan and commit.
	ctx := context.Background()
	if _, err := app.Inventory.ApplyPod(ctx, "create-thief", model.PodSpec{
		UID: "thief", Name: "thief", Namespace: "other", Priority: 1,
		Requests: model.Vector{CPU: 300, Memory: 128, Slots: 1},
	}); err != nil {
		t.Fatal(err)
	}
	unit, _, err := app.Queue.ClaimUnit(ctx, "thief-claim", "leader", time.Unix(1000, 0))
	if err != nil || unit.IsGang() || unit.Claim.PodUID != "thief" {
		t.Fatalf("thief claim %+v %v", unit, err)
	}
	thief := snapshot(t, app).Pods["thief"]
	thiefPlan := topology.Rank(snapshot(t, app), thief)
	if thiefPlan.Selected == nil {
		t.Fatal("thief could not plan")
	}
	if _, err := app.Binder.TryBind(ctx, "thief-bind", unit.Claim, thiefPlan, time.Unix(1000, 0)); err != nil {
		t.Fatalf("thief bind: %v", err)
	}
	// The group's plan is now stale: only 100 CPU remains for two 100-CPU members.
	_, err = app.Binder.TryBindGang(ctx, "gang-bind", claim, plan, time.Unix(1000, 0))
	if !errors.Is(err, model.ErrConflict) {
		t.Fatalf("expected conflict for stale gang, got %v", err)
	}
	w := snapshot(t, app)
	if len(w.Bindings) != 1 {
		t.Fatalf("stale gang published: %+v", w.Bindings)
	}
	if _, bound := w.Bindings["thief"]; !bound {
		t.Fatalf("thief not bound: %+v", w.Bindings)
	}
}

func snapshot(t *testing.T, app *api.App) model.World {
	t.Helper()
	w, err := app.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	return w
}
