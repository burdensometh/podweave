package state

import (
	"context"

	"podweave/model"
)

// Filter scopes inventory subscriptions to one namespace and a set of resource
// categories. Nodes are cluster scoped, so selecting a namespace removes them
// from the view. Empty fields select every scope and category.
type Filter struct {
	Namespace string
	Kinds     []string
}

const (
	KindNodes = "nodes"
	KindPods  = "pods"
	KindPDBs  = "pdbs"
)

// ParseFilter validates wire parameters. kinds is the comma separated list of
// canonical plural resource names.
func ParseFilter(namespace string, kinds []string) (Filter, error) {
	if namespace != "" && !model.Label(namespace) {
		return Filter{}, model.Invalid("namespace selector")
	}
	seen := map[string]bool{}
	selected := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		switch kind {
		case KindNodes, KindPods, KindPDBs:
		default:
			return Filter{}, model.Invalid("resource kind must be one of nodes, pods, pdbs")
		}
		if seen[kind] {
			continue
		}
		seen[kind] = true
		selected = append(selected, kind)
	}
	return Filter{Namespace: namespace, Kinds: selected}, nil
}

func (f Filter) All() bool { return len(f.Kinds) == 0 }

func (f Filter) Wants(kind string) bool {
	if f.All() {
		return true
	}
	for _, selected := range f.Kinds {
		if selected == kind {
			return true
		}
	}
	return false
}

// eventScope maps an event to the inventory table its subject belongs to.
// Scheduling-only events never change the inventory projection.
func eventScope(kind string) string {
	switch kind {
	case "NodeApplied", "NodeRetired", "DrainStarted":
		return KindNodes
	case "PodApplied", "TerminationObserved":
		return KindPods
	case "BudgetApplied":
		return KindPDBs
	}
	return ""
}

// Matches reports whether the event belongs to the selected inventory scope.
// The subject is resolved by UID against the current world: retired and
// terminated generations keep their records, so the namespace of a removal
// stays available even after the object has left the active projection.
func (f Filter) Matches(world model.World, event model.Event) bool {
	table := eventScope(event.Kind)
	if table == "" || !f.Wants(table) {
		return false
	}
	if table == KindNodes {
		// Nodes have no namespace. A namespace selection cannot include them.
		return f.Namespace == ""
	}
	if f.Namespace == "" {
		return true
	}
	switch table {
	case KindPods:
		record, found := world.Pods[event.Subject]
		return found && record.Namespace == f.Namespace
	case KindPDBs:
		record, found := world.PDBs[event.Subject]
		return found && record.Namespace == f.Namespace
	}
	return false
}

// WatchPage is a filtered slice of the retained event window. Through always
// tracks the global watermark consumed by the page, including commits whose
// events did not match the filter, so a subscriber can resume without gaps.
type WatchPage struct {
	APIVersion   string        `json:"apiVersion"`
	After        uint64        `json:"after"`
	Through      uint64        `json:"through"`
	OldestCursor uint64        `json:"oldestCursor"`
	Latest       uint64        `json:"latest"`
	Events       []model.Event `json:"events"`
}

func (s *Store) filteredPage(after uint64, limit int, filter Filter) (WatchPage, error) {
	floor := s.world.Version - uint64(len(s.events))
	page := WatchPage{
		APIVersion: model.Version, After: after, Through: after, OldestCursor: floor,
		Latest: s.world.Version, Events: []model.Event{},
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
	for _, event := range s.events[start:end] {
		if filter.Matches(s.world, event) {
			page.Events = append(page.Events, event)
		}
	}
	page.Through = after + uint64(end-start)
	return page, nil
}

// EventsFiltered pages retained events under a filter. Through still advances
// over non-matching commits within the retained window.
func (s *Store) EventsFiltered(after uint64, limit int, filter Filter) (WatchPage, error) {
	if limit < 1 || limit > 1000 {
		return WatchPage{}, model.Invalid("event limit must be within 1..1000")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.filteredPage(after, limit, filter)
}

// WaitFiltered blocks until the world moves past cursor, then returns the
// filtered page. A page with no matching events still carries the new global
// watermark so callers can emit a bookmark and keep resumable.
func (s *Store) WaitFiltered(ctx context.Context, cursor uint64, filter Filter) (WatchPage, error) {
	for {
		if err := ctx.Err(); err != nil {
			return WatchPage{}, err
		}
		s.mu.RLock()
		page, err := s.filteredPage(cursor, 100, filter)
		changed := s.changed
		s.mu.RUnlock()
		if err != nil {
			return page, err
		}
		if page.Through > cursor {
			return page, nil
		}
		select {
		case <-ctx.Done():
			return WatchPage{}, ctx.Err()
		case <-changed:
		}
	}
}

// AwaitFiltered is the long-poll primitive for a live filtered stream. It
// waits for the world to move past cursor and returns the next filtered page.
//
// The caller passes parkedFloor, the retention floor observed when it last
// held a page. If the floor has advanced past parkedFloor by the time this
// call wakes up, history between the two floors was compacted while the stream
// was parked, so ErrExpired is returned with the new floor and the caller must
// relist at the same scope instead of resuming across a gap.
func (s *Store) AwaitFiltered(ctx context.Context, cursor, parkedFloor uint64, filter Filter) (WatchPage, error) {
	for {
		if err := ctx.Err(); err != nil {
			return WatchPage{}, err
		}
		s.mu.RLock()
		floor := s.retentionFloor()
		page, err := s.filteredPage(cursor, 100, filter)
		changed := s.changed
		s.mu.RUnlock()
		if floor > parkedFloor {
			page.OldestCursor = floor
			return page, model.ErrExpired
		}
		if err != nil {
			return page, err
		}
		if page.Through > cursor {
			return page, nil
		}
		select {
		case <-ctx.Done():
			return WatchPage{}, ctx.Err()
		case <-changed:
		}
	}
}

// retentionFloor is the oldest cursor still served from the retained window.
func (s *Store) retentionFloor() uint64 {
	return s.world.Version - uint64(len(s.events))
}
