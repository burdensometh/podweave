package queue_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"podweave/api"
	"podweave/controller"
	"podweave/model"
	"podweave/queue"
	"podweave/topology"
)

func TestClaimExpiryNamespaceSlotAndABA(t *testing.T) {
	cfg := api.DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	cfg.DefaultSlots = 1
	ctx := context.Background()
	clock := controller.NewManualClock(time.Unix(10, 0))
	app, err := api.Open(cfg, api.Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	node := model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true, Allocatable: model.Res(model.ResourceCPU, 100, model.ResourceMemory, 100, model.ResourceSlots, 5)}
	if _, err := app.Inventory.ApplyNode(ctx, "node", node); err != nil {
		t.Fatal(err)
	}
	for i, ns := range []string{"a", "a", "b"} {
		uid := fmt.Sprintf("p%d", i)
		p := model.PodSpec{UID: uid, Name: uid, Namespace: ns, Priority: 9 - i, Requests: model.Res(model.ResourceCPU, 1, model.ResourceSlots, 1)}
		if _, err := app.Inventory.ApplyPod(ctx, "new-"+uid, p); err != nil {
			t.Fatal(err)
		}
	}
	first, _, err := app.Queue.ClaimNext(ctx, "claim1", "leader", clock.Now())
	if err != nil || first.PodUID != "p0" {
		t.Fatalf("first %+v %v", first, err)
	}
	second, _, err := app.Queue.ClaimNext(ctx, "claim2", "leader", clock.Now())
	if err != nil || second.PodUID != "p2" {
		t.Fatalf("second %+v %v", second, err)
	}
	if _, _, err := app.Queue.ClaimNext(ctx, "claim3", "leader", clock.Now()); !errors.Is(err, model.ErrNoChange) {
		t.Fatalf("namespace cap returned %v", err)
	}
	clock.Advance(cfg.QueuePolicy().Lease)
	replacement, _, err := app.Queue.ClaimNext(ctx, "claim4", "leader", clock.Now())
	if err != nil || replacement.PodUID != first.PodUID || replacement.Attempt != first.Attempt+1 {
		t.Fatalf("new attempt %+v %v", replacement, err)
	}
	world, err := app.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	plan := topology.Rank(world, world.Pods[first.PodUID])
	if _, err := app.Binder.TryBind(ctx, "stale-bind", first, plan, clock.Now()); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("old claim bound: %v", err)
	}
	if _, err := app.Binder.TryBind(ctx, "good-bind", replacement, plan, clock.Now()); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkWakeParked(b *testing.B) {
	world := model.Empty()
	now := time.Unix(1000, 0).UTC()
	for i := range 10000 {
		uid := fmt.Sprintf("p-%05d", i)
		ns := fmt.Sprintf("namespace-%02d", i%100)
		world.Pods[uid] = model.PodSpec{UID: uid, Namespace: ns, NodeSelector: model.Selector{"pool": ns}, Requests: model.Res(model.ResourceCPU, 100, model.ResourceMemory, 128, model.ResourceSlots, 1)}
		world.Queue[uid] = model.QueueEntry{PodUID: uid, State: model.Parked, NotBefore: now}
	}
	node := model.NodeRecord{UID: "node-1", Zone: "zone-a", Ready: true, Labels: model.Selector{"pool": "namespace-00"}, Allocatable: model.Res(model.ResourceCPU, 400, model.ResourceMemory, 512, model.ResourceSlots, 10)}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if woken := queue.Wake(&world, &node, "", "NodeChanged"); woken != 100 {
			b.Fatalf("woken %d", woken)
		}
		b.StopTimer()
		for uid, q := range world.Queue {
			q.State = model.Parked
			world.Queue[uid] = q
		}
		b.StartTimer()
	}
}
