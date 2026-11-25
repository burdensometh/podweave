package state

import (
	"context"

	"podweave/model"
)

type Page struct {
	APIVersion   string        `json:"apiVersion"`
	After        uint64        `json:"after"`
	Through      uint64        `json:"through"`
	OldestCursor uint64        `json:"oldestCursor"`
	Latest       uint64        `json:"latest"`
	Events       []model.Event `json:"events"`
}

func (s *Store) page(after uint64, limit int) (Page, error) {
	floor := s.world.Version - uint64(len(s.events))
	page := Page{
		APIVersion: model.Version, After: after, Through: after, OldestCursor: floor, Latest: s.world.Version,
		Events: []model.Event{},
	}
	switch {
	case s.stopped != nil:
		return page, s.stopped
	case after < floor:
		return page, model.ErrExpired
	case after > s.world.Version:
		return page, model.Conflict("watch cursor ahead of state")
	}
	start := int(after - floor)
	end := min(start+limit, len(s.events))
	page.Events = append(page.Events, s.events[start:end]...)
	page.Through = after + uint64(len(page.Events))
	return page, nil
}

func (s *Store) Events(after uint64, limit int) (Page, error) {
	if limit < 1 || limit > 1000 {
		return Page{}, model.Invalid("event limit must be within 1..1000")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.page(after, limit)
}

func (s *Store) Wait(ctx context.Context, after uint64) (Page, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Page{}, err
		}
		s.mu.RLock()
		page, err := s.page(after, 100)
		changed := s.changed
		s.mu.RUnlock()
		if err != nil || len(page.Events) > 0 {
			return page, err
		}
		select {
		case <-ctx.Done():
			return Page{}, ctx.Err()
		case <-changed:
		}
	}
}
