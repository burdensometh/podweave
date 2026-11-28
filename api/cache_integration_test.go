package api

import (
	"context"
	"testing"
	"time"

	"podweave/controller"
	"podweave/model"
	"podweave/topology"
)

func spreadPod(uid, namespace string, group model.Selector) model.PodSpec {
	return model.PodSpec{UID: uid, Name: uid, Namespace: namespace, ResourceVersion: 0,
		Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}, Labels: group,
		Spread: &model.SpreadRule{Selector: group, MaxSkew: 1}}
}

func putNodeZoned(t *testing.T, a *App, id, zone string) {
	t.Helper()
	n := model.NodeRecord{UID: id, Name: id, Zone: zone, Ready: true,
		Allocatable: model.Vector{CPU: 800, Memory: 1024, Slots: 8}}
	if _, err := a.Inventory.ApplyNode(context.Background(), "create-"+id, n); err != nil {
		t.Fatal(err)
	}
}

func assertCachedMatchesFull(t *testing.T, a *App, podUID string) {
	t.Helper()
	w := snapshot(t, a)
	pod, found := w.Pods[podUID]
	if !found {
		t.Fatalf("pod %s missing", podUID)
	}
	if err := a.Topology.Sync(a.Store); err != nil {
		t.Fatal(err)
	}
	cached := a.Topology.Plan(w, pod)
	full := topology.Rank(w, pod)
	if len(cached.Domains) != len(full.Domains) {
		t.Fatalf("domain count %d vs %d", len(cached.Domains), len(full.Domains))
	}
	for i := range full.Domains {
		if cached.Domains[i] != full.Domains[i] {
			t.Fatalf("domain %d cached %+v full %+v", i, cached.Domains[i], full.Domains[i])
		}
	}
	if (cached.Selected == nil) != (full.Selected == nil) ||
		cached.Selected != nil && *cached.Selected != *full.Selected {
		t.Fatalf("selection cached %+v full %+v", cached.Selected, full.Selected)
	}
}

// A cached plan must agree with the full baseline at every watermark while
// nodes relabel and residents come and go.
func TestCachedPlacementMatchesBaselineEndToEnd(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	group := model.Selector{"app": "web"}
	for i, zone := range []string{"zone-a", "zone-b", "zone-c"} {
		putNodeZoned(t, a, []string{"n-a", "n-b", "n-c"}[i], zone)
	}
	for _, uid := range []string{"w1", "w2", "w3"} {
		if _, err := a.Inventory.ApplyPod(context.Background(), "create-"+uid, spreadPod(uid, "web", group)); err != nil {
			t.Fatal(err)
		}
	}
	steps(t, a, 8)
	assertCachedMatchesFull(t, a, "w1")

	// Relabel a node between zones; cached counts must move with it.
	node := snapshot(t, a).Nodes["n-a"]
	node.Zone = "zone-b"
	if _, err := a.Inventory.ApplyNode(context.Background(), "relabel", node); err != nil {
		t.Fatal(err)
	}
	assertCachedMatchesFull(t, a, "w1")

	// Terminate nothing here, but admit a fresh pod and let it place.
	fresh := spreadPod("w4", "web", group)
	if _, err := a.Inventory.ApplyPod(context.Background(), "create-w4", fresh); err != nil {
		t.Fatal(err)
	}
	steps(t, a, 6)
	assertCachedMatchesFull(t, a, "w4")
}

// Reopening the state directory starts a fresh cache; its first plan must be
// the full population, not whatever the previous process had materialized.
func TestReopenRebuildsCacheFromWatermark(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	group := model.Selector{"app": "web"}
	putNodeZoned(t, a, "n-a", "zone-a")
	putNodeZoned(t, a, "n-b", "zone-b")
	putPodInGroup := func(uid string) {
		if _, err := a.Inventory.ApplyPod(context.Background(), "create-"+uid, spreadPod(uid, "web", group)); err != nil {
			t.Fatal(err)
		}
	}
	putPodInGroup("w1")
	putPodInGroup("w2")
	steps(t, a, 4)
	assertCachedMatchesFull(t, a, "w1")

	dir := a.Config.StateDirectory
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(Config{APIVersion: model.Version, Listen: "127.0.0.1:0", StateDirectory: dir,
		EventRetention: 256, SchedulerIntervalMS: 150, DefaultSlots: 2, ClaimLeaseMS: 15000,
		QueueBackoffMS: 1000, QueueMaxBackoffMS: 10000},
		Options{Clock: controller.NewManualClock(time.Unix(10000, 0))})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.Topology.Version() != 0 {
		t.Fatalf("reopened cache claims a watermark before seeding: %d", reopened.Topology.Version())
	}
	assertCachedMatchesFull(t, reopened, "w1")
}
