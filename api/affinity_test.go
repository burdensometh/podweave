package api

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"podweave/controller"
	"podweave/model"
	"podweave/topology"
)

type affinityFixture struct {
	app   *App
	clock *controller.ManualClock
}

func openAffinity(t *testing.T) affinityFixture {
	t.Helper()
	cfg := DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	clock := controller.NewManualClock(time.Unix(20000, 0))
	app, err := Open(cfg, Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	return affinityFixture{app: app, clock: clock}
}

func (f affinityFixture) node(t *testing.T, id, zone string, cpu int64) {
	t.Helper()
	n := model.NodeRecord{UID: id, Name: id, Zone: zone, Ready: true,
		Allocatable: model.Vector{CPU: cpu, Memory: 1 << 20, Slots: 4}}
	if _, err := f.app.Inventory.ApplyNode(context.Background(), "node-"+id, n); err != nil {
		t.Fatal(err)
	}
}

func (f affinityFixture) pod(t *testing.T, spec model.PodSpec) {
	t.Helper()
	if spec.Name == "" {
		spec.Name = spec.UID
	}
	if spec.Namespace == "" {
		spec.Namespace = "demo"
	}
	if spec.Requests.Slots == 0 {
		spec.Requests.Slots = 1
	}
	if spec.Requests.CPU == 0 {
		spec.Requests.CPU = 1
	}
	if _, err := f.app.Inventory.ApplyPod(context.Background(), "pod-"+spec.UID, spec); err != nil {
		t.Fatal(err)
	}
}

func (f affinityFixture) confirm(t *testing.T, uid string, ready bool) {
	t.Helper()
	w := snapshot(t, f.app)
	b, found := w.Bindings[uid]
	if !found {
		t.Fatalf("pod %s is not bound", uid)
	}
	f.report(t, fmt.Sprintf("ready-%s-%d", uid, w.Version), w, model.AgentEvent{PodUID: uid, NodeUID: b.NodeUID, BindingVersion: b.ResourceVersion,
		ExpectedReadyVersion: b.ReadyVersion, Ready: ready})
}

// report submits one readiness observation against an explicit snapshot so a
// test can hold a stale plan without racing an unrelated mutation.
func (f affinityFixture) report(t *testing.T, op string, w model.World, report model.AgentEvent) {
	t.Helper()
	if _, err := f.app.Binder.Confirm(context.Background(), op, report); err != nil {
		t.Fatal(err)
	}
}

func (f affinityFixture) steps(t *testing.T, n int) {
	t.Helper()
	for range n {
		if _, err := f.app.Scheduler.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// claim takes a scheduler claim for uid so tests can hold a plan between
// placement and commit.
func (f affinityFixture) claim(t *testing.T, uid string) model.Claim {
	t.Helper()
	claim, _, err := f.app.Queue.ClaimNext(context.Background(), "claim-"+uid, f.app.Scheduler.Owner, f.clock.Now())
	if err != nil || claim.PodUID != uid {
		t.Fatalf("claim %s: %+v %v", uid, claim, err)
	}
	return claim
}

func (f affinityFixture) zone(t *testing.T, uid string) string {
	t.Helper()
	w := snapshot(t, f.app)
	b, found := w.Bindings[uid]
	if !found {
		t.Fatalf("pod %s is not bound", uid)
	}
	return w.Nodes[b.NodeUID].Zone
}

func siteAffinity(selector model.Selector) *model.AffinityRule {
	return &model.AffinityRule{Selector: selector}
}

func TestAffinityFollowsReadyAnchorZone(t *testing.T) {
	f := openAffinity(t)
	f.node(t, "na", "zone-a", 1000)
	f.node(t, "nb", "zone-b", 1000)
	f.node(t, "nc", "zone-c", 1000)
	labels := model.Selector{"app": "web"}
	f.pod(t, model.PodSpec{UID: "web-1", Labels: labels, Affinity: siteAffinity(labels)})
	f.steps(t, 2)
	f.confirm(t, "web-1", true)
	anchorZone := f.zone(t, "web-1")
	f.pod(t, model.PodSpec{UID: "web-2", Labels: labels, Affinity: siteAffinity(labels)})
	f.steps(t, 2)
	if got := f.zone(t, "web-2"); got != anchorZone {
		t.Fatalf("follower landed in %s, anchor is in %s", got, anchorZone)
	}
}

func TestAffinityNonSelfMatchingWaitsThenJoinsAnchor(t *testing.T) {
	f := openAffinity(t)
	f.node(t, "na", "zone-a", 1000)
	f.node(t, "nb", "zone-b", 1000)
	f.node(t, "nc", "zone-c", 1000)
	anchor := model.Selector{"app": "web"}
	// The follower does not satisfy its own affinity selector, so it must wait.
	f.pod(t, model.PodSpec{UID: "reader", Labels: model.Selector{"role": "reader"}, Affinity: siteAffinity(anchor)})
	f.steps(t, 3)
	w := snapshot(t, f.app)
	if _, bound := w.Bindings["reader"]; bound {
		t.Fatal("follower bound without an anchor")
	}
	if w.Queue["reader"].State != model.Parked || w.Queue["reader"].Reason != topology.AffinityWaiting {
		t.Fatalf("follower should wait: %+v", w.Queue["reader"])
	}
	f.pod(t, model.PodSpec{UID: "web-1", Labels: anchor, Affinity: siteAffinity(anchor)})
	f.steps(t, 2)
	f.confirm(t, "web-1", true)
	anchorZone := f.zone(t, "web-1")
	f.clock.Advance(10 * time.Second)
	f.steps(t, 2)
	if got := f.zone(t, "reader"); got != anchorZone {
		t.Fatalf("follower joined %s, anchor is in %s", got, anchorZone)
	}
}

func TestAffinityBoundUnreadyFirstMemberBlocksOtherZones(t *testing.T) {
	f := openAffinity(t)
	// Zone-a fits exactly one member; the other zones have ample room, so a
	// second pod that ignored the provisional anchor would land elsewhere.
	f.node(t, "na", "zone-a", 1)
	f.node(t, "nb", "zone-b", 10000)
	f.node(t, "nc", "zone-c", 10000)
	labels := model.Selector{"app": "web"}
	f.pod(t, model.PodSpec{UID: "web-1", Labels: labels, Affinity: siteAffinity(labels)})
	f.steps(t, 2)
	firstZone := f.zone(t, "web-1")
	if firstZone != "zone-a" {
		t.Fatalf("first member bootstrapped in %s, want zone-a", firstZone)
	}
	// web-1 is bound but not Ready and the anchor zone is full. A second member
	// must not bootstrap zone-b or zone-c; it waits for the provisional anchor.
	f.pod(t, model.PodSpec{UID: "web-2", Labels: labels, Affinity: siteAffinity(labels)})
	f.steps(t, 3)
	w := snapshot(t, f.app)
	if _, bound := w.Bindings["web-2"]; bound {
		t.Fatalf("second member bootstrapped another domain: %+v", w.Bindings["web-2"])
	}
	if w.Queue["web-2"].State != model.Parked {
		t.Fatalf("second member should wait for the provisional anchor: %+v", w.Queue["web-2"])
	}
	plan := topology.Rank(w, w.Pods["web-2"])
	if plan.Affinity == nil || !plan.Affinity.Provisional || len(plan.Affinity.Zones) != 1 || plan.Affinity.Zones[0] != "zone-a" {
		t.Fatalf("provisional affinity %+v", plan.Affinity)
	}
	for _, c := range plan.Candidates {
		if c.Zone != "zone-a" && c.Reason != topology.AffinityMismatch {
			t.Fatalf("second member could bootstrap %s: %+v", c.Zone, c)
		}
	}
	// Once the first member is Ready and the anchor zone has capacity, the
	// waiting member binds to that same zone rather than another one.
	f.confirm(t, "web-1", true)
	node := w.Nodes["na"]
	node.Allocatable = model.Vector{CPU: 100, Memory: 1 << 20, Slots: 4}
	if _, err := f.app.Inventory.ApplyNode(context.Background(), "grow-na", node); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(10 * time.Second)
	f.steps(t, 2)
	if got := f.zone(t, "web-2"); got != firstZone {
		t.Fatalf("second member joined %s, first member is in %s", got, firstZone)
	}
}

func TestAffinityCommitReevaluatesWhenLastAnchorLeavesReady(t *testing.T) {
	f := openAffinity(t)
	ctx := context.Background()
	f.node(t, "na", "zone-a", 1000)
	f.node(t, "nb", "zone-b", 1000)
	f.node(t, "nc", "zone-c", 1000)
	anchor := model.Selector{"app": "web"}
	f.pod(t, model.PodSpec{UID: "web-1", Labels: anchor, Affinity: siteAffinity(anchor)})
	f.steps(t, 2)
	f.confirm(t, "web-1", true)
	// A non-self-matching follower is queued and planned against the live anchor.
	f.pod(t, model.PodSpec{UID: "reader", Labels: model.Selector{"role": "reader"}, Affinity: siteAffinity(anchor)})
	claim := f.claim(t, "reader")
	w := snapshot(t, f.app)
	stale := topology.Rank(w, w.Pods["reader"])
	if stale.Selected == nil {
		t.Fatalf("stale plan %+v", stale.Selected)
	}
	anchorZone := stale.Selected.Zone
	// The last Ready anchor loses readiness between plan and commit.
	f.confirm(t, "web-1", false)
	if _, err := f.app.Binder.TryBind(ctx, "bind-stale", claim, stale, f.clock.Now()); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale plan bound after anchor left Ready: %v", err)
	}
	// Re-evaluation keeps the follower waiting instead of binding another zone.
	f.steps(t, 2)
	w = snapshot(t, f.app)
	if _, bound := w.Bindings["reader"]; bound {
		t.Fatalf("follower bound in %s after the anchor left Ready", w.Nodes[w.Bindings["reader"].NodeUID].Zone)
	}
	if w.Queue["reader"].State != model.Parked || w.Queue["reader"].Reason != topology.AffinityWaiting {
		t.Fatalf("follower should keep waiting: %+v", w.Queue["reader"])
	}
	// Anchor returns Ready: the follower is then free to join that domain.
	f.confirm(t, "web-1", true)
	f.clock.Advance(10 * time.Second)
	f.steps(t, 2)
	if got := f.zone(t, "reader"); got != anchorZone {
		t.Fatalf("follower joined %s, anchor is in %s", got, anchorZone)
	}
}

func TestAffinitySelfMatchingReevaluatesToFirstDomain(t *testing.T) {
	f := openAffinity(t)
	ctx := context.Background()
	f.node(t, "na", "zone-a", 1000)
	f.node(t, "nb", "zone-b", 1000)
	labels := model.Selector{"app": "web"}
	f.pod(t, model.PodSpec{UID: "web-1", Labels: labels, Affinity: siteAffinity(labels)})
	f.steps(t, 2)
	f.confirm(t, "web-1", true)
	firstZone := f.zone(t, "web-1")
	f.pod(t, model.PodSpec{UID: "web-2", Labels: labels, Affinity: siteAffinity(labels)})
	claim := f.claim(t, "web-2")
	w := snapshot(t, f.app)
	stale := topology.Rank(w, w.Pods["web-2"])
	if stale.Selected == nil || stale.Selected.Zone != firstZone {
		t.Fatalf("stale plan %+v", stale.Selected)
	}
	// The Ready anchor drops between plan and commit. The first member is still
	// bound, so re-evaluation must keep the self-matching pod in that domain.
	f.confirm(t, "web-1", false)
	if _, err := f.app.Binder.TryBind(ctx, "bind-stale", claim, stale, f.clock.Now()); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("stale plan bound after anchor left Ready: %v", err)
	}
	w = snapshot(t, f.app)
	fresh := topology.Rank(w, w.Pods["web-2"])
	if fresh.Selected == nil || fresh.Selected.Zone != firstZone {
		t.Fatalf("re-evaluated plan %+v", fresh)
	}
	if fresh.Affinity == nil || !fresh.Affinity.Provisional {
		t.Fatalf("re-evaluated affinity %+v", fresh.Affinity)
	}
	if _, err := f.app.Binder.TryBind(ctx, "bind-fresh", claim, fresh, f.clock.Now()); err != nil {
		t.Fatalf("self-matching member should bind in its first domain: %v", err)
	}
	if got := f.zone(t, "web-2"); got != firstZone {
		t.Fatalf("self-matching member moved to %s from %s", got, firstZone)
	}
}

func TestAffinityRejectsEmptySelector(t *testing.T) {
	f := openAffinity(t)
	f.node(t, "na", "zone-a", 1000)
	_, err := f.app.Inventory.ApplyPod(context.Background(), "bad", model.PodSpec{
		UID: "bad", Name: "bad", Namespace: "demo", Requests: model.Vector{CPU: 1, Slots: 1},
		Affinity: &model.AffinityRule{},
	})
	if !errors.Is(err, model.ErrInvalid) {
		t.Fatalf("empty affinity selector accepted: %v", err)
	}
}
