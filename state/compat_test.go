package state_test

import (
	"context"
	"path/filepath"
	"runtime"
	"testing"

	"podweave/model"
	"podweave/state"
)

func snapshotDir(t *testing.T, name string) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate test file")
	}
	return filepath.Join(filepath.Dir(file), "..", "samples", "v1", "snapshots", name)
}

// TestFrozenV1SnapshotsReplayWithDiscreteResources opens every shipped v1
// ledger with the new resource model. Replay itself verifies every WAL frame
// digest and the checkpoint digest, so passing proves the old fixed three
// component records read back byte-for-byte while new dimensions read zero.
func TestFrozenV1SnapshotsReplayWithDiscreteResources(t *testing.T) {
	cases := map[string]struct {
		version  uint64
		bindings int
	}{
		"parked":            {35, 6},
		"active-nomination": {38, 6},
		"partial-drain":     {49, 4},
		"final":             {52, 3},
	}
	for name, want := range cases {
		t.Run(name, func(t *testing.T) {
			image, _, err := state.Replay(snapshotDir(t, name), 512)
			if err != nil {
				t.Fatalf("replay %s: %v", name, err)
			}
			w := image.World
			if w.Version != want.version || len(w.Bindings) != want.bindings {
				t.Fatalf("replayed ledger mismatch version=%d bindings=%d", w.Version, len(w.Bindings))
			}
			// Legacy binding requests must retain the exact three component values.
			for uid, b := range w.Bindings {
				pod := w.Pods[uid]
				if !b.Requests.Equal(pod.Requests) {
					t.Fatalf("binding %s requests %+v differ from pod %+v", uid, b.Requests, pod.Requests)
				}
				if b.Requests.Get(model.ResourceCPU) == 0 || b.Requests.Get(model.ResourceMemory) == 0 ||
					b.Requests.Get(model.ResourceSlots) != 1 {
					t.Fatalf("legacy binding %s lost its fixed components: %+v", uid, b.Requests)
				}
				if b.Requests.Get("gpu") != 0 {
					t.Fatalf("new dimension must read zero on legacy data: %+v", b.Requests)
				}
			}
			for _, n := range w.Nodes {
				if n.Allocatable.Get(model.ResourceCPU) != 2000 || n.Allocatable.Get(model.ResourceSlots) != 2 {
					t.Fatalf("node %s allocatable changed: %+v", n.UID, n.Allocatable)
				}
			}
			for _, op := range w.Operations {
				if op.Fingerprint == "" || op.Event.Version == 0 {
					t.Fatal("operation result did not read back")
				}
			}
		})
	}
}

// TestActiveNominationHeldQuantitiesSurviveReplay checks the partially filled
// reservation on the active-nomination cut, including zero entries.
func TestActiveNominationHeldQuantitiesSurviveReplay(t *testing.T) {
	image, _, err := state.Replay(snapshotDir(t, "active-nomination"), 512)
	if err != nil {
		t.Fatal(err)
	}
	n, found := image.World.Nominations["high"]
	if !found || n.State != model.NominationActive {
		t.Fatalf("active nomination missing: %+v", image.World.Nominations)
	}
	wantHeld := model.Res(model.ResourceCPU, 0, model.ResourceMemory, 134217728, model.ResourceSlots, 0)
	if !n.Held.Equal(wantHeld) {
		t.Fatalf("held reservation %+v want %+v", n.Held, wantHeld)
	}
	wantRequests := model.Res(model.ResourceCPU, 2000, model.ResourceMemory, 134217728, model.ResourceSlots, 1)
	if !n.Requests.Equal(wantRequests) {
		t.Fatalf("nomination requests %+v want %+v", n.Requests, wantRequests)
	}
}

// TestReopenDoesNotDoubleUsageAndReservations simulates an interrupted upgrade:
// a store is reopened on the same directory and the same operation is retried.
// Operation idempotency must return the original receipt without replaying any
// delta, so usage and reservations stay exactly once.
func TestReopenDoesNotDoubleUsageAndReservations(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	store, err := state.Open(dir, state.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = store.Commit(ctx, state.Command{ID: "op-node", Kind: "NodeApplied", Subject: "n", Value: model.NodeRecord{
		UID: "n", Name: "n", Zone: "z", ResourceVersion: 0, Ready: true,
		Allocatable: model.Res(model.ResourceCPU, 10, model.ResourceMemory, 10, model.ResourceSlots, 2, "gpu", 1),
	}}, func(w *model.World, e *model.Event) error {
		n := w.Nodes["n"]
		n.UID, n.Name, n.Zone, n.Ready = "n", "n", "z", true
		n.ResourceVersion = w.Version
		n.Allocatable = model.Res(model.ResourceCPU, 10, model.ResourceMemory, 10, model.ResourceSlots, 2, "gpu", 1)
		w.Nodes["n"] = n
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen on the same directory, as a process restart after an interruption.
	reopened, err := state.Open(dir, state.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	world, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if world.Version != 1 || !world.Nodes["n"].Allocatable.Equal(
		model.Res(model.ResourceCPU, 10, model.ResourceMemory, 10, model.ResourceSlots, 2, "gpu", 1)) {
		t.Fatalf("reopen altered or doubled the ledger: version=%d node=%+v", world.Version, world.Nodes["n"])
	}
	// Re-sending the identical operation returns the original receipt, no new version.
	result, err := reopened.Commit(ctx, state.Command{ID: "op-node", Kind: "NodeApplied", Subject: "n", Value: model.NodeRecord{
		UID: "n", Name: "n", Zone: "z", ResourceVersion: 0, Ready: true,
		Allocatable: model.Res(model.ResourceCPU, 10, model.ResourceMemory, 10, model.ResourceSlots, 2, "gpu", 1),
	}}, func(w *model.World, e *model.Event) error {
		t.Fatal("apply function must not run for a replayed operation")
		return nil
	})
	if err != nil || !result.Duplicate || result.Event.Version != 1 {
		t.Fatalf("duplicate operation not returned as receipt: %+v %v", result, err)
	}
	again, _ := reopened.Snapshot()
	if again.Version != 1 {
		t.Fatalf("replayed operation advanced the version to %d", again.Version)
	}
}
