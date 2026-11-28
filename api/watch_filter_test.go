package api

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"podweave/model"
	"podweave/state"
)

func inventoryTestApp(t *testing.T, retention int) *App {
	t.Helper()
	cfg := DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	cfg.EventRetention = retention
	app, err := Open(cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = app.Close() })
	return app
}

func seedScopedInventory(t *testing.T, app *App) {
	t.Helper()
	ctx := context.Background()
	inv := app.Inventory
	applyNode := func(uid, name string) {
		t.Helper()
		if _, err := inv.ApplyNode(ctx, "add-"+uid, model.NodeRecord{
			UID: uid, Name: name, Zone: "zone-a", Ready: true,
			Allocatable: model.Vector{CPU: 1000, Memory: 1024, Slots: 4},
		}); err != nil {
			t.Fatal(err)
		}
	}
	applyPod := func(uid, namespace string) {
		t.Helper()
		if _, err := inv.ApplyPod(ctx, "add-"+uid, model.PodSpec{
			UID: uid, Name: uid, Namespace: namespace, Priority: 1,
			Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1},
		}); err != nil {
			t.Fatal(err)
		}
	}
	applyBudget := func(uid, namespace string) {
		t.Helper()
		if _, err := inv.ApplyPDB(ctx, "add-"+uid, model.PDB{
			UID: uid, Name: uid, Namespace: namespace, MinAvailable: 1,
			Selector: model.Selector{"app": "web"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	applyNode("node-1", "worker-1") // v1
	applyPod("pod-a", "team-a")     // v2
	applyPod("pod-b", "team-b")     // v3
	applyBudget("pdb-a", "team-a")  // v4
	applyNode("node-2", "worker-2") // v5
}

func TestInventoryListScopeFilters(t *testing.T) {
	app := inventoryTestApp(t, 64)
	seedScopedInventory(t, app)
	server := httptest.NewServer(app.Handler())
	defer server.Close()

	get := func(query string) InventoryView {
		t.Helper()
		response, err := http.Get(server.URL + "/v1/inventory?" + query)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("status %d", response.StatusCode)
		}
		var view InventoryView
		if err := json.NewDecoder(response.Body).Decode(&view); err != nil {
			t.Fatal(err)
		}
		return view
	}

	full := get("")
	if viewCount(full) != 2+2+1 || full.Version != 5 {
		t.Fatalf("unfiltered list changed shape: %+v", full)
	}

	teamA := get("namespace=team-a")
	if len(teamA.Nodes) != 0 || len(teamA.Pods) != 1 || len(teamA.PDBs) != 1 {
		t.Fatalf("namespace filter leaked resources: nodes=%d pods=%d pdbs=%d",
			len(teamA.Nodes), len(teamA.Pods), len(teamA.PDBs))
	}
	if _, ok := teamA.Pods["pod-a"]; !ok {
		t.Fatal("team-a pod missing")
	}

	podsOnly := get("namespace=team-a&kinds=pods")
	if len(podsOnly.Pods) != 1 || len(podsOnly.PDBs) != 0 || len(podsOnly.Nodes) != 0 {
		t.Fatalf("kinds filter failed: %+v", podsOnly)
	}

	clusterNodes := get("kinds=nodes")
	if len(clusterNodes.Nodes) != 2 || len(clusterNodes.Pods) != 0 || len(clusterNodes.PDBs) != 0 {
		t.Fatalf("node-only list failed: %+v", clusterNodes)
	}

	response, err := http.Get(server.URL + "/v1/inventory?kinds=services")
	if err != nil || response.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid kind rejected: %v %v", response, err)
	}
	response.Body.Close()
}

func viewCount(view InventoryView) int {
	return len(view.Nodes) + len(view.Pods) + len(view.PDBs)
}

func TestFilteredWatchBookmarksAndMatchingEvents(t *testing.T) {
	app := inventoryTestApp(t, 64)
	seedScopedInventory(t, app)
	server := httptest.NewServer(app.Handler())
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet,
		server.URL+"/v1/watch?after=1&namespace=team-a", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("watch status %d", response.StatusCode)
	}

	reader := bufio.NewReader(response.Body)
	decode := func() WatchFrame {
		t.Helper()
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var frame WatchFrame
		if err := json.Unmarshal(line, &frame); err != nil {
			t.Fatal(err)
		}
		return frame
	}

	// One page covers v2..v5: matching events at v2 and v4, then a bookmark
	// carrying the global watermark past the non-matching commits at v3 and v5.
	var events []WatchFrame
	var bookmarks []WatchFrame
	for len(bookmarks) == 0 {
		frame := decode()
		switch frame.Type {
		case "EVENT":
			events = append(events, frame)
		case "BOOKMARK":
			bookmarks = append(bookmarks, frame)
		default:
			t.Fatalf("unexpected frame %+v", frame)
		}
	}
	if len(events) != 2 || events[0].Event.Subject != "pod-a" || events[1].Event.Subject != "pdb-a" {
		t.Fatalf("matching events filtered incorrectly: %+v", events)
	}
	if events[0].Event.Version != 2 || events[1].Event.Version != 4 {
		t.Fatalf("matching events out of global order: %+v", events)
	}
	if bookmarks[0].ResourceVersion != 5 {
		t.Fatalf("bookmark did not reach latest watermark: %+v", bookmarks[0])
	}

	// After the initial page, another non-matching commit advances only the
	// bookmark watermark while the stream stays resumable.
	if _, err := app.Inventory.ApplyPod(context.Background(), "pod-c", model.PodSpec{
		UID: "pod-c", Name: "pod-c", Namespace: "team-b", Priority: 1,
		Requests: model.Vector{CPU: 100, Memory: 128, Slots: 1},
	}); err != nil {
		t.Fatal(err)
	}
	idle := decode()
	if idle.Type != "BOOKMARK" || idle.ResourceVersion != 6 {
		t.Fatalf("idle interval did not advance resumable watermark: %+v", idle)
	}
}

func TestFilteredWatchReconnectDoesNotLoseEventsAcrossJumps(t *testing.T) {
	app := inventoryTestApp(t, 64)
	seedScopedInventory(t, app)
	server := httptest.NewServer(app.Handler())
	defer server.Close()

	// Simulate a client that bookmarked watermark 3 while disconnected, then
	// resumes: the matching event at v4 must still arrive even though v3 was a
	// non-matching commit in another namespace.
	request, _ := http.NewRequestWithContext(context.Background(), http.MethodGet,
		server.URL+"/v1/watch?after=3&namespace=team-a", nil)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	line, err := bufio.NewReader(response.Body).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var frame WatchFrame
	if err := json.Unmarshal(line, &frame); err != nil {
		t.Fatal(err)
	}
	if frame.Type != "EVENT" || frame.Event == nil || frame.Event.Version != 4 || frame.Event.Subject != "pdb-a" {
		t.Fatalf("resume lost matching event across sequence jump: %+v", frame)
	}
}

func TestWatchResetWhenCursorCompacts(t *testing.T) {
	app := inventoryTestApp(t, 4)
	seedScopedInventory(t, app) // versions 1..5, retention 4 keeps v2..v5, floor = 1
	server := httptest.NewServer(app.Handler())
	defer server.Close()

	// A cursor already outside retention is rejected up front with HTTP 410,
	// matching the v1 expired-cursor contract.
	response, err := http.Get(server.URL + "/v1/watch?after=0&namespace=team-a")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusGone {
		t.Fatalf("compacted cursor status = %d, want 410", response.StatusCode)
	}
	var problem Problem
	if err := json.NewDecoder(response.Body).Decode(&problem); err != nil {
		t.Fatal(err)
	}
	if problem.OldestCursor != 1 {
		t.Fatalf("410 did not report retention floor: %+v", problem)
	}

	// The same-scope LIST at the current watermark restores a consistent view.
	listResponse, err := http.Get(server.URL + "/v1/inventory?namespace=team-a")
	if err != nil {
		t.Fatal(err)
	}
	defer listResponse.Body.Close()
	var view InventoryView
	if err := json.NewDecoder(listResponse.Body).Decode(&view); err != nil {
		t.Fatal(err)
	}
	if view.Version < problem.OldestCursor || len(view.Pods) != 1 || len(view.PDBs) != 1 {
		t.Fatalf("relist view inconsistent after reset: %+v", view)
	}
}

func TestWatchResetFrameWhenRetentionCompactsMidStream(t *testing.T) {
	app := inventoryTestApp(t, 2)
	seedScopedInventory(t, app) // world at v5, retention 2 keeps v4..v5, floor 3
	server := httptest.NewServer(app.Handler())
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet,
		server.URL+"/v1/watch?after=4&namespace=team-a", nil)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("watch status %d", response.StatusCode)
	}
	reader := bufio.NewReader(response.Body)
	readFrame := func() WatchFrame {
		t.Helper()
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var frame WatchFrame
		if err := json.Unmarshal(line, &frame); err != nil {
			t.Fatal(err)
		}
		return frame
	}
	// Initial page only carries the bookmark at v5 (no team-a event past v4).
	if frame := readFrame(); frame.Type != "BOOKMARK" || frame.ResourceVersion != 5 {
		t.Fatalf("unexpected initial frame: %+v", frame)
	}
	// Settle the server into its blocking wait, parked at cursor 5 with the
	// retention floor at 3 (window [4,5]).
	time.Sleep(100 * time.Millisecond)

	// The first commit after parking already slides the floor from 3 to 4 as
	// v3 leaves the window. Because the floor moved while the stream was
	// parked, the server reports RESET with the new retention floor rather
	// than resuming across the compacted history.
	if _, err := app.Inventory.ApplyNode(ctx, "add-x1", model.NodeRecord{
		UID: "x1", Name: "x1", Zone: "zone-a", Ready: true,
		Allocatable: model.Vector{CPU: 1, Memory: 1, Slots: 1},
	}); err != nil {
		t.Fatal(err)
	}
	frame := readFrame()
	if frame.Type != "RESET" || frame.OldestCursor != 4 {
		t.Fatalf("compaction while parked did not emit RESET at floor: %+v", frame)
	}
}

func TestUnfilteredWatchFramingUnchanged(t *testing.T) {
	app := inventoryTestApp(t, 64)
	seedScopedInventory(t, app)
	server := httptest.NewServer(app.Handler())
	defer server.Close()

	response, err := http.Get(server.URL + "/v1/watch?after=0")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	scanner := bufio.NewScanner(response.Body)
	var versions []uint64
	for scanner.Scan() {
		var frame WatchFrame
		if err := json.Unmarshal(scanner.Bytes(), &frame); err != nil {
			t.Fatal(err)
		}
		if frame.Type != "EVENT" {
			t.Fatalf("unfiltered stream emitted %s frame", frame.Type)
		}
		versions = append(versions, frame.Event.Version)
		if len(versions) == 5 {
			break
		}
	}
	if len(versions) != 5 {
		t.Fatalf("expected five dense events, got %d", len(versions))
	}
	for i, version := range versions {
		if version != uint64(i+1) {
			t.Fatalf("dense event sequence broken: %+v", versions)
		}
	}
}

func TestEventsEndpointFilteringAndPaging(t *testing.T) {
	app := inventoryTestApp(t, 64)
	seedScopedInventory(t, app)
	server := httptest.NewServer(app.Handler())
	defer server.Close()

	response, err := http.Get(server.URL + "/v1/events?after=0&limit=10&namespace=team-a&kinds=pods")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var page state.WatchPage
	if err := json.NewDecoder(response.Body).Decode(&page); err != nil {
		t.Fatal(err)
	}
	if len(page.Events) != 1 || page.Events[0].Subject != "pod-a" || page.Through != 5 {
		t.Fatalf("filtered event page %+v", page)
	}

	// Unfiltered events still use the original page shape and contents.
	response, err = http.Get(server.URL + "/v1/events?after=0&limit=10")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var full state.Page
	if err := json.NewDecoder(response.Body).Decode(&full); err != nil {
		t.Fatal(err)
	}
	if len(full.Events) != 5 || full.Through != 5 {
		t.Fatalf("unfiltered event page changed: %+v", full)
	}
}
