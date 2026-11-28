package state_test

import (
	"context"
	"errors"
	"testing"

	"podweave/inventory"
	"podweave/model"
	"podweave/state"
)

func openFilterStore(t *testing.T, retention int) (*state.Store, context.Context) {
	t.Helper()
	store, err := state.Open(t.TempDir(), state.Options{Retention: retention})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, context.Background()
}

func node(uid, name string) model.NodeRecord {
	return model.NodeRecord{UID: uid, Name: name, Zone: "zone-a", Ready: true,
		Allocatable: model.Vector{CPU: 1000, Memory: 1024, Slots: 4}}
}

func pod(uid, namespace string) model.PodSpec {
	return model.PodSpec{UID: uid, Name: uid, Namespace: namespace, Priority: 1,
		Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1}}
}

func budget(uid, namespace string) model.PDB {
	return model.PDB{UID: uid, Name: uid, Namespace: namespace,
		Selector: model.Selector{"app": "web"}, MinAvailable: 1}
}

func TestFilteredEventsScopeNamespaceAndKind(t *testing.T) {
	store, ctx := openFilterStore(t, 64)
	inv := inventory.Inventory{Store: store}
	must := func(result state.Result, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		_ = result
	}
	must(inv.ApplyNode(ctx, "op-node", node("n1", "worker")))      // v1 node
	must(inv.ApplyPod(ctx, "op-pod-a", pod("pa", "team-a")))       // v2 pod team-a
	must(inv.ApplyPod(ctx, "op-pod-b", pod("pb", "team-b")))       // v3 pod team-b
	must(inv.ApplyPDB(ctx, "op-budget-a", budget("ba", "team-a"))) // v4 pdb team-a
	must(inv.ApplyNode(ctx, "op-node-2", node("n2", "edge")))      // v5 node

	demoOnly, err := state.ParseFilter("team-a", nil)
	if err != nil {
		t.Fatal(err)
	}
	page, err := store.EventsFiltered(0, 100, demoOnly)
	if err != nil {
		t.Fatal(err)
	}
	// Namespace selection excludes cluster scoped nodes entirely.
	if page.Through != 5 || page.Latest != 5 || len(page.Events) != 2 {
		t.Fatalf("team-a page %+v", page)
	}
	got := map[uint64]string{}
	for _, ev := range page.Events {
		got[ev.Version] = ev.Kind
	}
	if got[2] != "PodApplied" || got[4] != "BudgetApplied" {
		t.Fatalf("team-a matched wrong events: %+v", got)
	}

	podsOnly, err := state.ParseFilter("team-a", []string{state.KindPods})
	if err != nil {
		t.Fatal(err)
	}
	page, err = store.EventsFiltered(0, 100, podsOnly)
	if err != nil || len(page.Events) != 1 || page.Events[0].Subject != "pa" || page.Through != 5 {
		t.Fatalf("pods-only page %+v err=%v", page, err)
	}

	allPods, err := state.ParseFilter("", []string{state.KindPods})
	if err != nil {
		t.Fatal(err)
	}
	page, err = store.EventsFiltered(0, 100, allPods)
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("all-namespace pods %+v err=%v", page, err)
	}

	nodes, err := state.ParseFilter("", []string{state.KindNodes})
	if err != nil {
		t.Fatal(err)
	}
	page, err = store.EventsFiltered(0, 100, nodes)
	if err != nil || len(page.Events) != 2 {
		t.Fatalf("nodes page %+v err=%v", page, err)
	}

	// A namespace filter can never include cluster scoped nodes.
	scopedNodes, err := state.ParseFilter("team-a", []string{state.KindNodes})
	if err != nil {
		t.Fatal(err)
	}
	page, err = store.EventsFiltered(0, 100, scopedNodes)
	if err != nil || len(page.Events) != 0 || page.Through != 5 {
		t.Fatalf("scoped nodes must be empty %+v err=%v", page, err)
	}
}

func TestFilteredWaitAdvancesThroughNonMatchingCommits(t *testing.T) {
	store, ctx := openFilterStore(t, 64)
	inv := inventory.Inventory{Store: store}
	if _, err := inv.ApplyNode(ctx, "node-1", node("n1", "worker")); err != nil {
		t.Fatal(err)
	}
	teamA, _ := state.ParseFilter("team-a", nil)

	// A page starting at the current watermark blocks until a new commit.
	waited := make(chan state.WatchPage, 1)
	failed := make(chan error, 1)
	go func() {
		page, err := store.WaitFiltered(ctx, 1, teamA)
		if err != nil {
			failed <- err
			return
		}
		waited <- page
	}()

	// Commit a pod in another namespace: no matching event, but the global
	// watermark must still advance.
	if _, err := inv.ApplyPod(ctx, "other", pod("pb", "team-b")); err != nil {
		t.Fatal(err)
	}
	select {
	case page := <-waited:
		if len(page.Events) != 0 || page.Through != 2 || page.After != 1 {
			t.Fatalf("bookmark page did not advance watermark: %+v", page)
		}
	case err := <-failed:
		t.Fatal(err)
	}

	// A matching commit afterwards is still delivered without a gap.
	if _, err := inv.ApplyPod(ctx, "mine", pod("pa", "team-a")); err != nil {
		t.Fatal(err)
	}
	page, err := store.EventsFiltered(2, 100, teamA)
	if err != nil || len(page.Events) != 1 || page.Events[0].Subject != "pa" || page.Through != 3 {
		t.Fatalf("matching event lost after non-matching commit: %+v err=%v", page, err)
	}
}

func TestRetiredNodeGenerationStaysDistinctByUID(t *testing.T) {
	store, ctx := openFilterStore(t, 64)
	inv := inventory.Inventory{Store: store}
	created, err := inv.ApplyNode(ctx, "add-old", node("worker", "worker"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := inv.Retire(ctx, "retire-old", inventory.RetireNode{
		UID: "worker", ResourceVersion: created.Event.Version,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := inv.ApplyNode(ctx, "add-new", node("worker-2", "worker")); err != nil {
		t.Fatal(err)
	}
	nodes, _ := state.ParseFilter("", []string{state.KindNodes})
	page, err := store.EventsFiltered(0, 100, nodes)
	if err != nil || len(page.Events) != 3 {
		t.Fatalf("node generation events %+v err=%v", page, err)
	}
	if page.Events[0].Subject != "worker" || page.Events[0].Kind != "NodeApplied" ||
		page.Events[1].Subject != "worker" || page.Events[1].Kind != "NodeRetired" ||
		page.Events[2].Subject != "worker-2" || page.Events[2].Kind != "NodeApplied" {
		t.Fatalf("retirement and replacement not distinguished by UID: %+v", page.Events)
	}
	world, err := store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !world.Nodes["worker"].Retired || world.Nodes["worker-2"].Retired ||
		world.Nodes["worker"].Name != world.Nodes["worker-2"].Name {
		t.Fatalf("retired and replacement generations collapsed: %+v", world.Nodes)
	}
}

func TestFilteredCursorExpiryReturnsGone(t *testing.T) {
	store, ctx := openFilterStore(t, 2)
	inv := inventory.Inventory{Store: store}
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		if _, err := inv.ApplyNode(ctx, "add-"+id, node(id, id)); err != nil {
			t.Fatal(err)
		}
	}
	teamA, _ := state.ParseFilter("team-a", nil)
	page, err := store.EventsFiltered(0, 100, teamA)
	if !errors.Is(err, model.ErrExpired) || page.OldestCursor != 2 {
		t.Fatalf("expected expired cursor, got page=%+v err=%v", page, err)
	}
	// The cursor at the retention floor still resumes and tracks the watermark.
	page, err = store.EventsFiltered(2, 100, teamA)
	if err != nil || page.Through != 4 || len(page.Events) != 0 {
		t.Fatalf("floor resume failed: %+v err=%v", page, err)
	}
}

func TestParseFilterRejectsInvalidSelectors(t *testing.T) {
	if _, err := state.ParseFilter("Bad_NS", nil); !errors.Is(err, model.ErrInvalid) {
		t.Fatalf("namespace validation: %v", err)
	}
	if _, err := state.ParseFilter("", []string{"services"}); !errors.Is(err, model.ErrInvalid) {
		t.Fatalf("kind validation: %v", err)
	}
	filter, err := state.ParseFilter("team-a", []string{state.KindPods, state.KindPods})
	if err != nil || len(filter.Kinds) != 1 {
		t.Fatalf("duplicate kinds should dedupe: %+v err=%v", filter, err)
	}
}
