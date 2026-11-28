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
	"podweave/topology"
)

const healthLeaseMS = 1000

func leasedNode(t *testing.T, a *App, id string) model.NodeRecord {
	t.Helper()
	n := model.NodeRecord{
		UID: id, Name: id, Zone: "a", Ready: true, HealthLeaseMS: healthLeaseMS,
		Allocatable: model.Vector{CPU: 1000, Memory: 512, Slots: 4},
	}
	if _, err := a.Inventory.ApplyNode(context.Background(), "create-"+id, n); err != nil {
		t.Fatal(err)
	}
	return n
}

func heartbeat(t *testing.T, a *App, id string) {
	t.Helper()
	if _, err := a.Binder.ObserveHealth(context.Background(),
		"health-"+id+"-"+a.Scheduler.Clock.Now().Format("150405.000000000"),
		model.NodeHealth{NodeUID: id}, a.Scheduler.Clock.Now()); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}
}

// A leased node with no heartbeat yet is treated as expired: it accepts no new
// binding even though its inventory Ready flag stays true.
func TestLeasedNodeWithoutHeartbeatRejectsBinding(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	leasedNode(t, a, "n")
	putPod(t, a, "p", 100, 0)
	steps(t, a, 2)
	w := snapshot(t, a)
	if _, bound := w.Bindings["p"]; bound {
		t.Fatal("node without a health heartbeat accepted a binding")
	}
	if w.Queue["p"].State != model.Parked {
		t.Fatalf("expected parked, got %s", w.Queue["p"].State)
	}
	plan := topology.RankAt(w, w.Pods["p"], a.Scheduler.Clock.Now())
	if plan.Candidates[0].Reason != topology.NodeLeaseExpired {
		t.Fatalf("reason = %q", plan.Candidates[0].Reason)
	}
}

// After the first heartbeat the node schedules normally; advancing time past the
// lease deadline expires it again without removing residents or their capacity.
func TestLeaseExpiryKeepsResidentsButBlocksNewBindingsAndPDB(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	leasedNode(t, a, "n")
	resident := model.PodSpec{UID: "resident", Name: "resident", Namespace: "demo", Priority: 0,
		Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}, Labels: model.Selector{"app": "demo"}}
	if _, err := a.Inventory.ApplyPod(ctx, "create-resident", resident); err != nil {
		t.Fatal(err)
	}
	heartbeat(t, a, "n")
	steps(t, a, 2)
	// Drive the resident to Ready through its agent report.
	w := snapshot(t, a)
	b := w.Bindings["resident"]
	ready := model.AgentEvent{PodUID: b.PodUID, NodeUID: b.NodeUID, BindingVersion: b.ResourceVersion, Ready: true}
	if _, err := a.Binder.Confirm(ctx, "ready-resident", ready, a.Scheduler.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	// A matching PDB with one ready resident initially counts it.
	if _, err := a.Inventory.ApplyPDB(ctx, "pdb", model.PDB{
		UID: "b", Name: "b", Namespace: "demo", Selector: model.Selector{"app": "demo"}, MinAvailable: 1,
	}); err != nil {
		t.Fatal(err)
	}
	before := snapshot(t, a)
	checks := disruption.CountAt(before, a.Scheduler.Clock.Now()).Current()
	if len(checks) != 1 || checks[0].Ready != 1 {
		t.Fatalf("healthy PDB count %+v", checks)
	}

	// Submit a second pod while the lease is still valid: it should bind.
	putPod(t, a, "second", 100, 0)
	steps(t, a, 2)
	if _, bound := snapshot(t, a).Bindings["second"]; !bound {
		t.Fatal("healthy leased node refused a new binding")
	}

	// Advance beyond the lease without a heartbeat.
	clk := a.Scheduler.Clock.(*controller.ManualClock)
	clk.Advance(time.Duration(healthLeaseMS+10) * time.Millisecond)
	expired := snapshot(t, a)
	node := expired.Nodes["n"]
	if !node.HealthLeaseExpired(a.Scheduler.Clock.Now()) {
		t.Fatal("node did not expire")
	}
	// Residents and their resource usage remain.
	if len(expired.Bindings) != 2 || expired.Used("n", nil).Slots != 2 {
		t.Fatalf("residents were released: %+v", expired.Bindings)
	}
	// The node no longer contributes Ready to the PDB.
	checks = disruption.CountAt(expired, a.Scheduler.Clock.Now()).Current()
	if checks[0].Ready != 0 {
		t.Fatalf("expired node still contributes PDB Ready: %+v", checks)
	}
	// A new pod cannot bind to the expired node.
	putPod(t, a, "third", 100, 0)
	steps(t, a, 2)
	if _, bound := snapshot(t, a).Bindings["third"]; bound {
		t.Fatal("expired node accepted a new binding")
	}
	// The node remains in the inventory with Ready=true (lifecycle untouched).
	if !snapshot(t, a).Nodes["n"].Ready {
		t.Fatal("lease expiry flipped the inventory Ready flag")
	}
}

// A fresh heartbeat after expiry re-enables scheduling using the same node UID,
// lease deadline and residents. Cordon state still forbids new bindings.
func TestHeartbeatRecoveryResumesUnderCurrentIdentityAndCordon(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	leasedNode(t, a, "n")
	putPod(t, a, "p", 100, 0)
	heartbeat(t, a, "n")
	steps(t, a, 2)
	if _, bound := snapshot(t, a).Bindings["p"]; !bound {
		t.Fatal("healthy node did not bind")
	}
	clk := a.Scheduler.Clock.(*controller.ManualClock)
	clk.Advance(time.Duration(healthLeaseMS+10) * time.Millisecond)

	// Cordon while expired, then recover with a heartbeat: cordon must still block.
	node := snapshot(t, a).Nodes["n"]
	if _, err := a.Planner.StartDrain(ctx, "cordon", disruption.DrainRequest{
		NodeUID: node.UID, NodeVersion: node.ResourceVersion,
	}, a.Scheduler.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	heartbeat(t, a, "n")
	recovered := snapshot(t, a)
	rec := recovered.Nodes["n"]
	if rec.HealthLeaseExpired(a.Scheduler.Clock.Now()) || rec.CordonVersion == 0 {
		t.Fatalf("recovery/cordon state wrong: %+v", rec)
	}
	putPod(t, a, "blocked", 100, 0)
	steps(t, a, 2)
	if _, bound := snapshot(t, a).Bindings["blocked"]; bound {
		t.Fatal("recovered but cordoned node accepted a binding")
	}

	// The deadline is reused from the latest heartbeat: advancing past it expires
	// the same UID again without any re-registration.
	clk.Advance(time.Duration(healthLeaseMS+10) * time.Millisecond)
	if !snapshot(t, a).Nodes["n"].HealthLeaseExpired(a.Scheduler.Clock.Now()) {
		t.Fatal("recovered node did not expire on the same lease deadline")
	}
}

// Restarting the controller keeps the configured lease and the last heartbeat
// deadline: a node expired before reopening stays expired against the same clock.
func TestLeaseStateSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.StateDirectory = dir
	clk := controller.NewManualClock(time.Unix(10000, 0))
	app, err := Open(cfg, Options{Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	leasedNode(t, app, "n")
	heartbeat(t, app, "n")
	putPod(t, app, "p", 100, 0)
	steps(t, app, 2)
	if w, _ := app.Store.Snapshot(); w.Bindings["p"].NodeUID != "n" {
		t.Fatal("expected binding before restart")
	}
	clk.Advance(time.Duration(healthLeaseMS+10) * time.Millisecond)
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(cfg, Options{Clock: clk})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	w, err := reopened.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	node := w.Nodes["n"]
	if !node.HealthLeaseEnabled() || !node.HealthLeaseExpired(clk.Now()) {
		t.Fatalf("lease state lost across restart: %+v", node)
	}
	if len(w.Bindings) != 1 || w.Used("n", nil).Slots != 1 {
		t.Fatal("resident was released across restart")
	}
	putPod(t, reopened, "q", 100, 0)
	steps(t, reopened, 2)
	if w, _ := reopened.Store.Snapshot(); w.Bindings["q"].NodeUID == "n" {
		t.Fatal("expired node accepted a new binding after restart")
	}
	// A post-restart heartbeat on the same UID restores scheduling.
	heartbeat(t, reopened, "n")
	steps(t, reopened, 2)
	if w, _ := reopened.Store.Snapshot(); w.Bindings["q"].NodeUID != "n" {
		t.Fatal("recovered node did not bind after restart")
	}
}

// Toggling the lease on an existing node: removing it restores legacy Ready-only
// behaviour immediately; re-enabling it conservatively expires until a fresh
// heartbeat rather than trusting a stale LastHealthAt.
func TestLeaseToggleOnExistingNode(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	leasedNode(t, a, "n")
	heartbeat(t, a, "n")
	clk := a.Scheduler.Clock.(*controller.ManualClock)
	clk.Advance(2 * time.Second)
	w := snapshot(t, a)
	if !w.Nodes["n"].HealthLeaseExpired(clk.Now()) {
		t.Fatal("fixture should be expired")
	}
	// Remove the lease via an inventory update, preserving the stale timestamp.
	updated := w.Nodes["n"]
	updated.ResourceVersion = w.Nodes["n"].ResourceVersion
	updated.HealthLeaseMS = 0
	if _, err := a.Inventory.ApplyNode(ctx, "remove-lease", updated); err != nil {
		t.Fatal(err)
	}
	after := snapshot(t, a).Nodes["n"]
	if after.HealthLeaseEnabled() || after.HealthLeaseExpired(clk.Now()) {
		t.Fatalf("legacy toggle state wrong: %+v", after)
	}
	// The stale heartbeat timestamp is retained but inert without a lease.
	if after.LastHealthAt.IsZero() {
		t.Fatal("expected LastHealthAt to be preserved across the inventory update")
	}
	// Re-enable the lease; the stale heartbeat must not grant readiness.
	again := snapshot(t, a).Nodes["n"]
	again.ResourceVersion = after.ResourceVersion
	again.HealthLeaseMS = healthLeaseMS
	if _, err := a.Inventory.ApplyNode(ctx, "add-lease", again); err != nil {
		t.Fatal(err)
	}
	if !snapshot(t, a).Nodes["n"].HealthLeaseExpired(clk.Now()) {
		t.Fatal("re-enabled lease trusted a stale heartbeat")
	}
	heartbeat(t, a, "n")
	if snapshot(t, a).Nodes["n"].HealthLeaseExpired(clk.Now()) {
		t.Fatal("fresh heartbeat did not renew the re-enabled lease")
	}
}

// A node configured without a lease keeps the legacy Ready-only behaviour:
// heartbeats are rejected and expiry never gates scheduling.
func TestLegacyNodeWithoutLeaseIgnoresHealthLease(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	putNode(t, a, "legacy", "legacy", 500)
	putPod(t, a, "p", 100, 0)
	steps(t, a, 2)
	if _, bound := snapshot(t, a).Bindings["p"]; !bound {
		t.Fatal("legacy node failed to schedule")
	}
	clk := a.Scheduler.Clock.(*controller.ManualClock)
	clk.Advance(24 * time.Hour)
	w := snapshot(t, a)
	if w.Nodes["legacy"].HealthLeaseEnabled() || w.Nodes["legacy"].HealthLeaseExpired(a.Scheduler.Clock.Now()) {
		t.Fatal("legacy node acquired lease semantics")
	}
	if _, err := a.Binder.ObserveHealth(ctx, "hb-legacy", model.NodeHealth{NodeUID: "legacy"}, a.Scheduler.Clock.Now()); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("legacy heartbeat returned %v", err)
	}
}

// When a leased node expires while an active nomination targets it, the
// reservation can no longer commit and the controller cancels it.
func TestLeaseExpiryCancelsActiveNomination(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	// A small node that fills with one low-priority resident, then a high pod.
	leasedNode(t, a, "n")
	heartbeat(t, a, "n")
	putPod(t, a, "low", 1000, 0)
	steps(t, a, 2)
	putPod(t, a, "high", 1000, 9)
	steps(t, a, 2)
	w := snapshot(t, a)
	n, active := w.Nominations["high"]
	if !active || n.State != model.NominationActive || n.NodeUID != "n" {
		t.Fatalf("expected active nomination on n: %+v", w.Nominations)
	}
	// Expire the lease before the victims finish terminating.
	clk := a.Scheduler.Clock.(*controller.ManualClock)
	clk.Advance(time.Duration(healthLeaseMS+10) * time.Millisecond)
	ok, reason := binding.CanCommitAt(snapshot(t, a), n, a.Scheduler.Clock.Now())
	if ok || reason != "NodeUnavailable" {
		t.Fatalf("expired nomination commit: ok=%v reason=%q", ok, reason)
	}
	// A controller step cancels the reservation rather than binding onto an expired node.
	if _, err := a.Scheduler.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if got := snapshot(t, a).Nominations["high"].State; got != model.NominationCancelled {
		t.Fatalf("nomination state = %q", got)
	}
	if _, bound := snapshot(t, a).Bindings["high"]; bound {
		t.Fatal("expired node received the nominated pod")
	}
}

// Retired UIDs and unknown nodes cannot renew health, and cannot take new bindings.
func TestHealthHeartbeatRejectsRetiredAndUnknownNode(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	ctx := context.Background()
	leasedNode(t, a, "n")
	heartbeat(t, a, "n")
	w := snapshot(t, a)
	if _, err := a.Inventory.Retire(ctx, "retire", inventory.RetireNode{UID: w.Nodes["n"].UID, ResourceVersion: w.Nodes["n"].ResourceVersion}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Binder.ObserveHealth(ctx, "hb-retired", model.NodeHealth{NodeUID: "n"}, a.Scheduler.Clock.Now()); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("retired heartbeat returned %v", err)
	}
	if _, err := a.Binder.ObserveHealth(ctx, "hb-unknown", model.NodeHealth{NodeUID: "ghost"}, a.Scheduler.Clock.Now()); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("unknown heartbeat returned %v", err)
	}
}
