package state

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"podweave/model"
)

func record(ctx context.Context, store *Store, id string, value int) (Result, error) {
	return store.Commit(ctx, Command{ID: id, Kind: "Fixture", Subject: "fixture", Value: value},
		func(_ *model.World, event *model.Event) error { event.Reason = "Checked"; return nil })
}

func TestOperationAfterLostReplyAndExpiredWatch(t *testing.T) {
	cut := errors.New("reply discarded after durable state")
	dir := t.TempDir()
	store, err := Open(dir, Options{Retention: 2, Hooks: Hooks{
		AfterSync: func(e model.Event) error {
			if e.Operation == "first" {
				return cut
			}
			return nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := record(ctx, store, "first", 1); !errors.Is(err, cut) {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("two writers acquired state")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(dir, Options{Retention: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if result, err := record(ctx, store, "first", 1); err != nil || !result.Duplicate || result.Event.Version != 1 {
		t.Fatalf("receipt %+v %v", result, err)
	}
	if _, err := record(ctx, store, "first", 10); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("id reuse returned %v", err)
	}
	if _, err := record(ctx, store, "second", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := record(ctx, store, "third", 3); err != nil {
		t.Fatal(err)
	}
	page, err := store.Events(0, 10)
	if !errors.Is(err, model.ErrExpired) || page.OldestCursor != 1 {
		t.Fatalf("expired cursor %+v %v", page, err)
	}
	page, err = store.Events(1, 10)
	if err != nil || page.Through != 3 || len(page.Events) != 2 {
		t.Fatalf("retained cursor %+v %v", page, err)
	}
	if err := store.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if _, err := record(ctx, store, "fourth", 4); err != nil {
		t.Fatal(err)
	}
	if image, _, err := Replay(dir, 2); err != nil || image.World.Version != 4 || image.Events[0].Operation != "third" {
		t.Fatalf("checkpoint continuation %+v %v", image.Events, err)
	}
}

func TestTornTailRepairedButCommittedCorruptionRejected(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := record(ctx, store, "committed", 3); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, walName)
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	appendTail := append(append([]byte{}, good...), []byte("{\"apiVersion\":\"pod")...)
	if err := os.WriteFile(path, appendTail, 0o600); err != nil {
		t.Fatal(err)
	}
	store, err = Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if entry, err := store.Receipt("committed"); err != nil || entry.Event.Version != 1 {
		t.Fatalf("receipt %+v %v", entry, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	actual, err := os.ReadFile(path)
	if err != nil || len(actual) != len(good) {
		t.Fatal("uncommitted tail was not removed")
	}
	actual[len(actual)-5] ^= 1
	if err := os.WriteFile(path, actual, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("modified framed record was accepted")
	}
}

func TestDeltasServeExactContiguousWindow(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir(), Options{Retention: 3})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	record(ctx, store, "a", 1)
	record(ctx, store, "b", 2)
	if deltas, latest, err := store.Deltas(0); err != nil || latest != 2 || len(deltas) != 0 {
		t.Fatalf("zero watermark %+v %d %v", deltas, latest, err)
	}
	if deltas, latest, err := store.Deltas(1); err != nil || latest != 2 || len(deltas) != 1 || deltas[0].Version != 2 {
		t.Fatalf("caught-up read %+v %d %v", deltas, latest, err)
	}
	for i, id := range []string{"c", "d", "e"} {
		if _, err := record(ctx, store, id, i); err != nil {
			t.Fatal(err)
		}
	}
	// Only the last three versions remain; an older watermark cannot be served.
	if deltas, latest, err := store.Deltas(2); err != nil || latest != 5 || len(deltas) != 3 || deltas[0].Version != 3 {
		t.Fatalf("windowed read %+v %d %v", deltas, latest, err)
	}
	if deltas, latest, err := store.Deltas(1); err != nil || latest != 5 || len(deltas) != 0 {
		t.Fatalf("compacted watermark should force a rebuild: %+v %d %v", deltas, latest, err)
	}
	if deltas, latest, err := store.Deltas(5); err != nil || latest != 5 || len(deltas) != 0 {
		t.Fatalf("latest watermark %+v %d %v", deltas, latest, err)
	}
}
