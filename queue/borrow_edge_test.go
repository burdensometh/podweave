package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"podweave/api"
	"podweave/controller"
	"podweave/model"
	"podweave/queue"
)

// Expired claims release their slot even before being re-claimed, so an idle
// lent slot becomes lendable again after the lease lapses.
func TestExpiredBorrowedSlotIsReleased(t *testing.T) {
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
	// Pool is full while leases are live.
	submit(t, app, "a3", "alpha", 8)
	if _, _, err := app.Queue.ClaimNext(ctx, "c3", "leader", clock.Now()); !errors.Is(err, model.ErrNoChange) {
		t.Fatalf("expected full pool, got %v", err)
	}
	// After the lease lapses the borrowed slot is free again (no live claim).
	// Ordered scan re-claims the highest-priority expired pod first; the point
	// is that acquisition now succeeds rather than returning ErrNoChange.
	clock.Advance(time.Duration(app.Config.ClaimLeaseMS) * time.Millisecond)
	replacement, _, err := app.Queue.ClaimNext(ctx, "c4", "leader", clock.Now())
	if err != nil || replacement.Attempt != 2 {
		t.Fatalf("expired slot reclaim %+v %v", replacement, err)
	}
	w, _ := app.Store.Snapshot()
	if count := len(w.Queue); count != 3 {
		t.Fatalf("unexpected queue size %d", count)
	}
}

// Home reclaim must win over borrowing from a different idle peer: even though
// gamma has an idle slot, beta recalls its own lent slot for a local pod.
func TestReclaimBeatsBorrowingFromPeer(t *testing.T) {
	app, clock := borrowApp(t, map[string]int{"alpha": 1, "beta": 1, "gamma": 1},
		[]string{"alpha", "beta", "gamma"})
	ctx := context.Background()
	submit(t, app, "a1", "alpha", 10)
	submit(t, app, "a2", "alpha", 9)
	if _, _, err := app.Queue.ClaimNext(ctx, "c1", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := app.Queue.ClaimNext(ctx, "c2", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	// gamma stays completely idle and could lend, but beta must reclaim first.
	submit(t, app, "b1", "beta", 1)
	claim, _, err := app.Queue.ClaimNext(ctx, "c3", "leader", clock.Now())
	if err != nil || claim.PodUID != "b1" {
		t.Fatalf("home reclaim %+v %v", claim, err)
	}
	w, _ := app.Store.Snapshot()
	if w.Queue["b1"].SlotLender != "" {
		t.Fatalf("b1 must take its own home slot, not borrow gamma: %+v", w.Queue["b1"])
	}
	if w.Queue["a2"].State != model.Admitted || w.Queue["a2"].Reason != model.ReclaimReason {
		t.Fatalf("a2 should be reclaimed: %+v", w.Queue["a2"])
	}
}

// The /v1/queue view exposes slot ownership through the namespaces section.
func TestQueueViewShowsSlotOwnership(t *testing.T) {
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
	req := httptest.NewRequest("GET", "/v1/queue", nil)
	rec := httptest.NewRecorder()
	app.Handler().ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("queue status %d: %s", rec.Code, rec.Body.String())
	}
	var view struct {
		Namespaces []queue.NamespaceUsage `json:"namespaces"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&view); err != nil {
		t.Fatal(err)
	}
	rows := map[string]queue.NamespaceUsage{}
	for _, n := range view.Namespaces {
		rows[n.Namespace] = n
	}
	if rows["beta"].Lent != 1 || !rows["beta"].Borrowing || rows["beta"].IdleSlots != 0 {
		t.Fatalf("beta view %+v", rows["beta"])
	}
	if rows["alpha"].Borrowed != 1 || rows["alpha"].HomeClaims != 1 {
		t.Fatalf("alpha view %+v", rows["alpha"])
	}
}

// Borrowing policy rejects malformed configuration.
func TestBorrowingPolicyValidation(t *testing.T) {
	cfg := api.DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	cfg.BorrowingNamespaces = []string{"ok", "ok"}
	if _, err := api.Open(cfg, api.Options{Clock: controller.NewManualClock(time.Unix(1, 0))}); err == nil {
		t.Fatal("duplicate borrowing namespace accepted")
	}
	cfg.BorrowingNamespaces = []string{"Bad Name"}
	if _, err := api.Open(cfg, api.Options{Clock: controller.NewManualClock(time.Unix(1, 0))}); err == nil {
		t.Fatal("invalid borrowing namespace label accepted")
	}
}
