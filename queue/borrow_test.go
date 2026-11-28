package queue_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"podweave/api"
	"podweave/controller"
	"podweave/disruption"
	"podweave/model"
	"podweave/queue"
	"podweave/topology"
)

func borrowApp(t *testing.T, slots map[string]int, borrowers []string) (*api.App, *controller.ManualClock) {
	t.Helper()
	cfg := api.DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	cfg.DefaultSlots = 1
	cfg.NamespaceSlots = slots
	cfg.BorrowingNamespaces = borrowers
	clock := controller.NewManualClock(time.Unix(1000, 0))
	app, err := api.Open(cfg, api.Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	ctx := context.Background()
	node := model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true,
		Allocatable: model.Vector{CPU: 1000, Memory: 1000, Slots: 64}}
	if _, err := app.Inventory.ApplyNode(ctx, "node", node); err != nil {
		t.Fatal(err)
	}
	return app, clock
}

func submit(t *testing.T, app *api.App, uid, namespace string, priority int) {
	t.Helper()
	p := model.PodSpec{UID: uid, Name: uid, Namespace: namespace, Priority: priority,
		Requests: model.Vector{CPU: 1, Memory: 1, Slots: 1}}
	if _, err := app.Inventory.ApplyPod(context.Background(), "new-"+uid, p); err != nil {
		t.Fatal(err)
	}
}

func usageFor(t *testing.T, app *api.App, now time.Time, namespace string) queue.NamespaceUsage {
	t.Helper()
	w, err := app.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range queue.Accounting(w, app.Queue.Policy, now) {
		if row.Namespace == namespace {
			return row
		}
	}
	t.Fatalf("namespace %s missing from accounting", namespace)
	return queue.NamespaceUsage{}
}

// A borrowing-enabled namespace with no free home slot takes an idle slot lent
// by a peer; the lent slot is attributed to exactly one in-flight attempt.
func TestBorrowIdleSlotAndVisibleOwnership(t *testing.T) {
	app, clock := borrowApp(t, map[string]int{"alpha": 1, "beta": 1}, []string{"alpha", "beta"})
	ctx := context.Background()
	submit(t, app, "a1", "alpha", 10)
	submit(t, app, "a2", "alpha", 9)

	first, _, err := app.Queue.ClaimNext(ctx, "claim-a1", "leader", clock.Now())
	if err != nil || first.PodUID != "a1" {
		t.Fatalf("first claim %+v %v", first, err)
	}
	// beta is idle and lends its home slot to alpha's second runnable pod.
	second, _, err := app.Queue.ClaimNext(ctx, "claim-a2", "leader", clock.Now())
	if err != nil || second.PodUID != "a2" {
		t.Fatalf("borrowed claim %+v %v", second, err)
	}
	w, err := app.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if lender := w.Queue["a2"].SlotLender; lender != "beta" {
		t.Fatalf("a2 should occupy beta's lent slot, got %q", lender)
	}
	alpha := usageFor(t, app, clock.Now(), "alpha")
	beta := usageFor(t, app, clock.Now(), "beta")
	if alpha.HomeClaims != 1 || alpha.Borrowed != 1 || alpha.Lent != 0 || alpha.IdleSlots != 0 {
		t.Fatalf("alpha accounting %+v", alpha)
	}
	if beta.HomeClaims != 0 || beta.Lent != 1 || beta.Borrowed != 0 || beta.IdleSlots != 0 {
		t.Fatalf("beta accounting %+v", beta)
	}
}

// A namespace outside the borrowing pool neither lends idle slots nor borrows.
func TestNonBorrowingNamespaceKeepsItsSlots(t *testing.T) {
	app, clock := borrowApp(t, map[string]int{"alpha": 1, "gamma": 1}, []string{"alpha"})
	ctx := context.Background()
	submit(t, app, "a1", "alpha", 10)
	submit(t, app, "a2", "alpha", 9)

	if c, _, err := app.Queue.ClaimNext(ctx, "c1", "leader", clock.Now()); err != nil || c.PodUID != "a1" {
		t.Fatalf("a1 %+v %v", c, err)
	}
	// Only a2 remains runnable. gamma is not a lender, so no slot is available.
	if _, _, err := app.Queue.ClaimNext(ctx, "c2", "leader", clock.Now()); !errors.Is(err, model.ErrNoChange) {
		t.Fatalf("expected no borrowable slot, got %v", err)
	}
	gamma := usageFor(t, app, clock.Now(), "gamma")
	if gamma.Borrowing || gamma.IdleSlots != 1 || gamma.Lent != 0 {
		t.Fatalf("gamma should keep its idle slot: %+v", gamma)
	}
	// gamma's own pod still claims its home slot once submitted.
	submit(t, app, "g1", "gamma", 8)
	if c, _, err := app.Queue.ClaimNext(ctx, "c3", "leader", clock.Now()); err != nil || c.PodUID != "g1" {
		t.Fatalf("g1 %+v %v", c, err)
	}
}

// When a lending namespace gets a runnable local pod, the next claim recalls a
// lent slot before any further borrowing, invalidating the foreign attempt.
func TestReclaimPrioritizesHomeQuotaAndInvalidatesAttempt(t *testing.T) {
	app, clock := borrowApp(t, map[string]int{"alpha": 1, "beta": 1}, []string{"alpha", "beta"})
	ctx := context.Background()
	submit(t, app, "a1", "alpha", 10)
	submit(t, app, "a2", "alpha", 9)

	c1, _, err := app.Queue.ClaimNext(ctx, "claim-a1", "leader", clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	borrowed, _, err := app.Queue.ClaimNext(ctx, "claim-a2", "leader", clock.Now())
	if err != nil || borrowed.PodUID != "a2" {
		t.Fatalf("borrow %+v %v", borrowed, err)
	}
	// beta now has a runnable pod but its only home slot is lent to a2.
	submit(t, app, "b1", "beta", 1)
	recalled, _, err := app.Queue.ClaimNext(ctx, "claim-b1", "leader", clock.Now())
	if err != nil || recalled.PodUID != "b1" {
		t.Fatalf("reclaim claim %+v %v", recalled, err)
	}
	w, _ := app.Store.Snapshot()
	if w.Queue["b1"].SlotLender != "" || w.Queue["b1"].State != model.Claimed {
		t.Fatalf("b1 should own a reclaimed home slot: %+v", w.Queue["b1"])
	}
	victim := w.Queue["a2"]
	if victim.State != model.Admitted || victim.Reason != model.ReclaimReason ||
		victim.SlotLender != "" || victim.Attempt != borrowed.Attempt {
		t.Fatalf("reclaimed attempt not invalidated in place: %+v", victim)
	}
	// The reclaimed pod keeps its original submission sequence and no backoff.
	original := victim.SubmitSequence
	if victim.SubmitSequence != original || victim.Failures != 0 || !victim.NotBefore.IsZero() {
		t.Fatalf("reclaim altered ordering or added backoff: %+v", victim)
	}
	// The stale borrowed attempt can no longer bind.
	plan := topology.Rank(w, w.Pods["a2"])
	if _, err := app.Binder.TryBind(ctx, "stale-bind", borrowed, plan, clock.Now()); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale borrowed attempt bound: %v", err)
	}
	// A structurally valid preemption plan still fails inside the transaction
	// because Current() rejects the dead attempt.
	nom := disruption.PreemptionPlan{
		APIVersion: model.Version, Version: w.Version, PodUID: "a2", PodVersion: borrowed.PodVersion,
		Selected: &disruption.Alternative{NodeUID: "n", Victims: []string{"a1"}},
	}
	if _, err := app.Planner.Nominate(ctx, "stale-nominate", borrowed, nom, clock.Now()); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale borrowed attempt nominated: %v", err)
	}
	// The still-valid first claim is untouched.
	if w.Queue["a1"].State != model.Claimed || w.Queue["a1"].Attempt != c1.Attempt {
		t.Fatalf("unrelated claim disturbed: %+v", w.Queue["a1"])
	}
	beta := usageFor(t, app, clock.Now(), "beta")
	if beta.Lent != 0 || beta.HomeClaims != 1 {
		t.Fatalf("beta slot not returned: %+v", beta)
	}
}

// After reclaim, the invalidated pod is immediately re-runnable (no backoff)
// and can borrow another idle slot while preserving its submit order.
func TestReclaimedPodRerunsWithoutBackoff(t *testing.T) {
	app, clock := borrowApp(t, map[string]int{"alpha": 1, "beta": 1, "gamma": 1},
		[]string{"alpha", "beta", "gamma"})
	ctx := context.Background()
	submit(t, app, "a1", "alpha", 10)
	submit(t, app, "a2", "alpha", 9)
	if _, _, err := app.Queue.ClaimNext(ctx, "c1", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	borrowed, _, err := app.Queue.ClaimNext(ctx, "c2", "leader", clock.Now())
	if err != nil || borrowed.PodUID != "a2" {
		t.Fatal(err)
	}
	submit(t, app, "b1", "beta", 1)
	if _, _, err := app.Queue.ClaimNext(ctx, "c3", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	w, _ := app.Store.Snapshot()
	if w.Queue["a2"].State != model.Admitted || !w.Queue["a2"].NotBefore.IsZero() {
		t.Fatalf("reclaimed pod should be admitted with no backoff: %+v", w.Queue["a2"])
	}
	// gamma is idle, so the re-queued pod borrows gamma's slot on the next claim.
	again, _, err := app.Queue.ClaimNext(ctx, "c4", "leader", clock.Now())
	if err != nil || again.PodUID != "a2" || again.Attempt != borrowed.Attempt+1 {
		t.Fatalf("re-run claim %+v %v", again, err)
	}
	w, _ = app.Store.Snapshot()
	if w.Queue["a2"].SlotLender != "gamma" {
		t.Fatalf("expected borrow from gamma, got %q", w.Queue["a2"].SlotLender)
	}
}

// A lent slot is never double-booked: once lent, it cannot be lent again until
// released or reclaimed.
func TestLentSlotHasSingleOwner(t *testing.T) {
	app, clock := borrowApp(t, map[string]int{"alpha": 1, "beta": 1}, []string{"alpha", "beta"})
	ctx := context.Background()
	submit(t, app, "a1", "alpha", 10)
	submit(t, app, "a2", "alpha", 9)
	if _, _, err := app.Queue.ClaimNext(ctx, "c1", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := app.Queue.ClaimNext(ctx, "c2", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	// Both alpha's home slot and beta's lent slot are now occupied: no slot left.
	submit(t, app, "a3", "alpha", 8)
	if _, _, err := app.Queue.ClaimNext(ctx, "c3", "leader", clock.Now()); !errors.Is(err, model.ErrNoChange) {
		t.Fatalf("expected exhausted pool, got %v", err)
	}
	beta := usageFor(t, app, clock.Now(), "beta")
	if beta.Lent != 1 || beta.IdleSlots != 0 {
		t.Fatalf("beta slot double-booked: %+v", beta)
	}
}
