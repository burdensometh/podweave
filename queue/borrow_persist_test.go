package queue_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"podweave/api"
	"podweave/controller"
	"podweave/model"
	"podweave/state"
)

// Slot ownership (SlotLender) and the reclaimed state survive both WAL replay
// and checkpoint compaction across a controller restart.
func TestBorrowingStateSurvivesRestartAndCheckpoint(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "state")
	cfg := api.DefaultConfig()
	cfg.StateDirectory = dir
	cfg.DefaultSlots = 1
	cfg.NamespaceSlots = map[string]int{"alpha": 1, "beta": 1}
	cfg.BorrowingNamespaces = []string{"alpha", "beta"}
	clock := controller.NewManualClock(time.Unix(1000, 0))

	open := func() *api.App {
		app, err := api.Open(cfg, api.Options{Clock: clock})
		if err != nil {
			t.Fatal(err)
		}
		return app
	}
	app := open()
	node := model.NodeRecord{UID: "n", Name: "n", Zone: "a", Ready: true,
		Allocatable: model.Vector{CPU: 1000, Memory: 1000, Slots: 64}}
	if _, err := app.Inventory.ApplyNode(ctx, "node", node); err != nil {
		t.Fatal(err)
	}
	submit(t, app, "a1", "alpha", 10)
	submit(t, app, "a2", "alpha", 9)
	if _, _, err := app.Queue.ClaimNext(ctx, "c1", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := app.Queue.ClaimNext(ctx, "c2", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}
	submit(t, app, "b1", "beta", 1)
	if _, _, err := app.Queue.ClaimNext(ctx, "c3", "leader", clock.Now()); err != nil {
		t.Fatal(err)
	}

	expectedVersion := func(w model.World) uint64 { return w.Version }
	live, err := app.Store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	version := expectedVersion(live)
	if live.Queue["a2"].Reason != model.ReclaimReason || live.Queue["b1"].State != model.Claimed {
		t.Fatalf("pre-restart state wrong: %+v %+v", live.Queue["a2"], live.Queue["b1"])
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}

	// WAL-only replay after restart.
	replayed := open()
	image, _, err := state.Replay(dir, cfg.EventRetention)
	if err != nil {
		t.Fatalf("WAL replay rejected lending state: %v", err)
	}
	if image.World.Version != version {
		t.Fatalf("replayed version %d != %d", image.World.Version, version)
	}
	if image.World.Queue["a2"].Reason != model.ReclaimReason || image.World.Queue["a2"].SlotLender != "" {
		t.Fatalf("reclaim did not survive WAL replay: %+v", image.World.Queue["a2"])
	}

	// Checkpoint compaction, then replay the compacted snapshot.
	if err := replayed.Store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := replayed.Close(); err != nil {
		t.Fatal(err)
	}
	compacted, _, err := state.Replay(dir, cfg.EventRetention)
	if err != nil {
		t.Fatalf("checkpoint replay rejected lending state: %v", err)
	}
	if compacted.World.Version != version {
		t.Fatalf("compacted version %d != %d", compacted.World.Version, version)
	}
	if compacted.World.Queue["a2"].State != model.Admitted ||
		compacted.World.Queue["a2"].Reason != model.ReclaimReason {
		t.Fatalf("reclaim lost across checkpoint: %+v", compacted.World.Queue["a2"])
	}
}
