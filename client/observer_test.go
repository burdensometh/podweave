package client

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"podweave/api"
	"podweave/model"
	"podweave/state"
)

type reconnectSource struct {
	lists   []api.InventoryView
	streams []Stream
	at      int
}

func (s *reconnectSource) List(context.Context) (api.InventoryView, error) {
	if s.at >= len(s.lists) {
		return api.InventoryView{}, errors.New("unexpected relist")
	}
	result := s.lists[s.at]
	s.at++
	return result, nil
}

func (s *reconnectSource) OpenWatch(_ context.Context, version uint64) (Stream, error) {
	if s.at == 0 || s.at > len(s.streams) || s.lists[s.at-1].Version != version {
		return nil, errors.New("wrong watch watermark")
	}
	return s.streams[s.at-1], nil
}

func (s *reconnectSource) ListScoped(ctx context.Context, _ state.Filter) (api.InventoryView, error) {
	return s.List(ctx)
}

func (s *reconnectSource) OpenScopedWatch(ctx context.Context, version uint64, _ state.Filter) (Stream, error) {
	return s.OpenWatch(ctx, version)
}

type brokenWatch struct{}

func (brokenWatch) Next() (model.Event, error) { return model.Event{}, io.EOF }
func (brokenWatch) Close() error               { return nil }

func TestObserverRelistsAfterDropWithoutReusingOldUID(t *testing.T) {
	old := api.InventoryView{APIVersion: model.Version, Version: 2, Nodes: map[string]model.NodeRecord{"old": {UID: "old"}}, Pods: map[string]model.PodSpec{}, PDBs: map[string]model.PDB{}}
	fresh := api.InventoryView{APIVersion: model.Version, Version: 6, Nodes: map[string]model.NodeRecord{"new": {UID: "new"}}, Pods: map[string]model.PodSpec{}, PDBs: map[string]model.PDB{}}
	src := &reconnectSource{lists: []api.InventoryView{old, fresh}, streams: []Stream{brokenWatch{}, brokenWatch{}}}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var seen []InventoryObservation
	var reported []error
	stop := errors.New("done after relist")
	observer := Observer{
		Source: src, Retry: time.Millisecond,
		Observe: func(o InventoryObservation) error {
			seen = append(seen, o)
			if len(seen) == 2 {
				return stop
			}
			return nil
		},
		Warn: func(err error) { reported = append(reported, err) },
	}
	if err := observer.Run(ctx); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	if len(reported) != 1 || !errors.Is(reported[0], io.EOF) || len(seen) != 2 || seen[0].Relist || !seen[1].Relist {
		t.Fatalf("observations %+v, warnings %+v", seen, reported)
	}
	if len(seen[1].Inventory.Nodes) != 1 || seen[1].Inventory.Nodes["new"].UID != "new" || seen[1].Inventory.Version != 6 {
		t.Fatalf("invalid replacement: %+v", seen[1])
	}
}
