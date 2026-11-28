package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"podweave/api"
	"podweave/model"
	"podweave/state"
)

func frameServer(t *testing.T, frames ...string) (*httptest.Server, *Client) {
	t.Helper()
	body := strings.Join(frames, "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	c, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return server, c
}

func eventLine(version uint64, kind, subject string) string {
	return `{"type":"EVENT","event":{"resourceVersion":` +
		strconv.FormatUint(version, 10) + `,"operation":"op","kind":"` + kind + `","subject":"` + subject + `"}}` + "\n"
}

func TestFilteredWatchSkipsBookmarksAndKeepsCursor(t *testing.T) {
	frames := []string{
		eventLine(2, "PodApplied", "pod-a"),
		`{"type":"BOOKMARK","resourceVersion":3}` + "\n",
		eventLine(4, "BudgetApplied", "pdb-a"),
		`{"type":"BOOKMARK","resourceVersion":5}` + "\n",
	}
	_, c := frameServer(t, frames...)
	filter, _ := state.ParseFilter("team-a", nil)
	watch, err := c.WatchFiltered(context.Background(), 1, filter)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()

	first, err := watch.Next()
	if err != nil || first.Version != 2 || first.Subject != "pod-a" {
		t.Fatalf("first event %+v err=%v", first, err)
	}
	second, err := watch.Next()
	if err != nil || second.Version != 4 || second.Subject != "pdb-a" {
		t.Fatalf("second event %+v err=%v", second, err)
	}
	// The server closes after the final bookmark; Next consumes it while
	// advancing the cursor to the global watermark, then reports EOF.
	_, err = watch.Next()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after bookmark, got %v", err)
	}
	if watch.Cursor() != 5 {
		t.Fatalf("cursor did not track bookmark watermark: %d", watch.Cursor())
	}
}

func TestWatchResetMapsToGone(t *testing.T) {
	frames := []string{
		eventLine(2, "PodApplied", "pod-a"),
		`{"type":"RESET","oldestCursor":7}` + "\n",
	}
	_, c := frameServer(t, frames...)
	filter, _ := state.ParseFilter("team-a", nil)
	watch, err := c.WatchFiltered(context.Background(), 1, filter)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if _, err := watch.Next(); err != nil {
		t.Fatal(err)
	}
	_, err = watch.Next()
	var httpErr HTTPError
	if !errors.As(err, &httpErr) || httpErr.Problem.Code != http.StatusGone || httpErr.Problem.OldestCursor != 7 {
		t.Fatalf("RESET not mapped to 410: %v", err)
	}
	if !errors.Is(err, model.ErrExpired) {
		t.Fatalf("RESET error does not unwrap to ErrExpired: %v", err)
	}
}

func TestUnfilteredWatchRequiresDenseSequence(t *testing.T) {
	// A gap in an unfiltered stream is a protocol violation.
	frames := []string{eventLine(2, "PodApplied", "p"), eventLine(4, "PodApplied", "q")}
	_, c := frameServer(t, frames...)
	watch, err := c.Watch(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if _, err := watch.Next(); err != nil {
		t.Fatal(err)
	}
	if _, err := watch.Next(); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("dense stream accepted a gap: %v", err)
	}
}

func TestFilteredWatchEncodesScopeQuery(t *testing.T) {
	var seen string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.URL.RawQuery
		w.Header().Set("Content-Type", "application/x-ndjson")
	}))
	defer server.Close()
	c, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	filter, _ := state.ParseFilter("team-a", []string{state.KindPods, state.KindPDBs})
	watch, err := c.WatchFiltered(context.Background(), 9, filter)
	if err != nil {
		t.Fatal(err)
	}
	defer watch.Close()
	if !strings.Contains(seen, "after=9") ||
		!strings.Contains(seen, "namespace=team-a") ||
		!strings.Contains(seen, "kinds=pods%2Cpdbs") {
		t.Fatalf("filtered watch query wrong: %s", seen)
	}
}

// scopedSource records which filter each call used so the observer's relist
// behavior can be asserted.
type scopedSource struct {
	lists      []api.InventoryView
	filters    []state.Filter
	streams    []Stream
	listCalls  int
	watchCalls int
}

func (s *scopedSource) List(context.Context) (api.InventoryView, error) {
	return s.ListScoped(context.Background(), state.Filter{})
}

func (s *scopedSource) OpenWatch(_ context.Context, version uint64) (Stream, error) {
	return s.streams[s.watchCalls], nil
}

func (s *scopedSource) ListScoped(_ context.Context, filter state.Filter) (api.InventoryView, error) {
	s.filters = append(s.filters, filter)
	view := s.lists[s.listCalls]
	s.listCalls++
	return view, nil
}

func (s *scopedSource) OpenScopedWatch(_ context.Context, _ uint64, filter state.Filter) (Stream, error) {
	s.filters = append(s.filters, filter)
	stream := s.streams[s.watchCalls]
	s.watchCalls++
	return stream, nil
}

type scriptedWatch struct {
	events []model.Event
	err    error
}

func (w *scriptedWatch) Next() (model.Event, error) {
	if len(w.events) == 0 {
		return model.Event{}, w.err
	}
	ev := w.events[0]
	w.events = w.events[1:]
	return ev, nil
}

func (*scriptedWatch) Close() error { return nil }

func TestObserverRelistsAtSameScopeAfterReset(t *testing.T) {
	filter, _ := state.ParseFilter("team-a", []string{state.KindPods})
	first := api.InventoryView{
		APIVersion: model.Version, Version: 3,
		Nodes: map[string]model.NodeRecord{},
		Pods:  map[string]model.PodSpec{"pod-a": {UID: "pod-a", Namespace: "team-a"}},
		PDBs:  map[string]model.PDB{},
	}
	mid := api.InventoryView{
		APIVersion: model.Version, Version: 4,
		Nodes: map[string]model.NodeRecord{},
		Pods:  map[string]model.PodSpec{"pod-a": {UID: "pod-a", Namespace: "team-a"}},
		PDBs:  map[string]model.PDB{},
	}
	second := api.InventoryView{
		APIVersion: model.Version, Version: 9,
		Nodes: map[string]model.NodeRecord{},
		Pods:  map[string]model.PodSpec{"pod-a": {UID: "pod-a", Namespace: "team-a"}},
		PDBs:  map[string]model.PDB{},
	}
	// First stream delivers one matching event then dies with a compaction.
	resetErr := HTTPError{Problem: api.Problem{Code: http.StatusGone, OldestCursor: 6}}
	streams := []Stream{
		&scriptedWatch{events: []model.Event{{Version: 4, Kind: "PodApplied", Subject: "pod-a"}}, err: resetErr},
		brokenWatch{},
	}
	src := &scopedSource{lists: []api.InventoryView{first, mid, second}, streams: streams}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var seen []InventoryObservation
	stop := errors.New("observed relist")
	observer := Observer{
		Source: src, Filter: filter, Retry: time.Millisecond,
		Observe: func(o InventoryObservation) error {
			seen = append(seen, o)
			if len(seen) == 3 {
				return stop
			}
			return nil
		},
	}
	if err := observer.Run(ctx); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if len(seen) != 3 || !seen[2].Relist || seen[2].Inventory.Version != 9 {
		t.Fatalf("relist observation missing: %+v", seen)
	}
	// Every list and watch after the reset must carry the same scope.
	for _, used := range src.filters {
		if used.Namespace != "team-a" || len(used.Kinds) != 1 || used.Kinds[0] != state.KindPods {
			t.Fatalf("relist lost the filter scope: %+v", used)
		}
	}
}
