package queue

import (
	"cmp"
	"context"
	"slices"
	"time"

	"podweave/model"
	"podweave/state"
)

type Policy struct {
	DefaultSlots   int            `json:"defaultSlots"`
	NamespaceSlots map[string]int `json:"namespaceSlots,omitempty"`
	// BorrowingNamespaces names the namespaces whose idle home slots form a
	// shared pool. Only a listed namespace can lend an idle slot or borrow one.
	BorrowingNamespaces []string      `json:"borrowingNamespaces,omitempty"`
	Lease               time.Duration `json:"lease"`
	Backoff             time.Duration `json:"backoff"`
	MaxBackoff          time.Duration `json:"maxBackoff"`
}

func (p Policy) Validate() error {
	if p.DefaultSlots < 1 || p.DefaultSlots > 1000 || p.Lease <= 0 || p.Lease > time.Hour ||
		p.Backoff <= 0 || p.MaxBackoff < p.Backoff || p.MaxBackoff > time.Hour {
		return model.Invalid("queue slot, lease or retry limits")
	}
	for ns, n := range p.NamespaceSlots {
		if !model.Label(ns) || n < 0 || n > 1000 {
			return model.Invalid("namespace slot override")
		}
	}
	seen := make(map[string]bool, len(p.BorrowingNamespaces))
	for _, ns := range p.BorrowingNamespaces {
		if !model.Label(ns) || seen[ns] {
			return model.Invalid("borrowing namespace entry")
		}
		seen[ns] = true
	}
	return nil
}

func (p Policy) Slots(namespace string) int {
	if n, found := p.NamespaceSlots[namespace]; found {
		return n
	}
	return p.DefaultSlots
}

func (p Policy) borrowing(namespace string) bool {
	for _, ns := range p.BorrowingNamespaces {
		if ns == namespace {
			return true
		}
	}
	return false
}

type Queue struct {
	Store  *state.Store
	Policy Policy
}

func Admit(w *model.World, p model.PodSpec) error {
	if current, exists := w.Queue[p.UID]; exists {
		if current.State == model.Bound || current.State == model.Nominated || current.State == model.Finished {
			return model.Conflict("cannot re-admit owned or finished pod")
		}
		current.PodVersion = p.ResourceVersion
		current.LeaveClaim(model.Admitted, "PodUpdated")
		current.Failures = 0
		w.Queue[p.UID] = current
		return nil
	}
	w.Queue[p.UID] = model.QueueEntry{
		PodUID: p.UID, PodVersion: p.ResourceVersion, SubmitSequence: w.Version, State: model.Admitted, Reason: "PodSubmitted",
	}
	return nil
}

func Ordered(w model.World) []model.QueueEntry {
	rows := make([]model.QueueEntry, 0, len(w.Queue))
	for _, q := range w.Queue {
		rows = append(rows, q)
	}
	slices.SortFunc(rows, func(a, b model.QueueEntry) int {
		if order := cmp.Compare(w.Pods[b.PodUID].Priority, w.Pods[a.PodUID].Priority); order != 0 {
			return order
		}
		if order := cmp.Compare(a.SubmitSequence, b.SubmitSequence); order != 0 {
			return order
		}
		return cmp.Compare(a.PodUID, b.PodUID)
	})
	return rows
}

func (q Queue) ClaimNext(ctx context.Context, id, owner string, now time.Time) (model.Claim, state.Result, error) {
	if !model.Token(owner) || now.IsZero() {
		return model.Claim{}, state.Result{}, model.Invalid("claim owner or time")
	}
	cmd := state.Command{ID: id, Kind: "Claim", Subject: owner}
	var claim model.Claim
	result, err := q.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		decision, ok := planClaim(w, q.Policy, now)
		if !ok {
			return model.ErrNoChange
		}
		if decision.reclaim != nil {
			// Invalidate the in-flight attempt that borrowed the home slot. Its
			// pod falls back to ADMITTED with the same submit sequence and no
			// backoff, so the old claim can neither bind nor preempt.
			victim := *decision.reclaim
			victim.LeaveClaim(model.Admitted, model.ReclaimReason)
			w.Queue[victim.PodUID] = victim
			event.Reason = decision.entry.PodUID
		}
		next := decision.entry
		if next.Attempt == ^uint64(0) {
			return model.Invalid("attempt counter exhausted")
		}
		next.Attempt++
		next.LeaveClaim(model.Claimed, "SchedulerClaimed")
		next.ClaimOwner = owner
		next.ExpiresAt = now.UTC().Add(q.Policy.Lease)
		next.ClaimVersion = w.Version
		next.SlotLender = decision.lender
		w.Queue[next.PodUID] = next
		event.Reason = next.PodUID
		claim = next.Claim()
		return nil
	})
	if err != nil {
		return model.Claim{}, state.Result{}, err
	}
	if result.Duplicate {
		w, err := q.Store.Snapshot()
		if err != nil {
			return model.Claim{}, result, err
		}
		entry := w.Queue[result.Event.Reason]
		if entry.State != model.Claimed || entry.ClaimVersion != result.Event.Version {
			return model.Claim{}, result, model.ErrExpired
		}
		claim = entry.Claim()
	}
	return claim, result, nil
}

func Current(w *model.World, claim model.Claim, now time.Time) (model.QueueEntry, error) {
	q, exists := w.Queue[claim.PodUID]
	if !exists {
		return model.QueueEntry{}, model.ErrNotFound
	}
	if q.State != model.Claimed || q.Claim() != claim {
		return model.QueueEntry{}, model.Conflict("claim no longer owns the pod")
	}
	if !now.Before(q.ExpiresAt) {
		return model.QueueEntry{}, model.ErrExpired
	}
	return q, nil
}

func (q Queue) Park(ctx context.Context, id string, claim model.Claim, reason string, now time.Time, expected *uint64) (state.Result, error) {
	if !model.Token(reason) {
		return state.Result{}, model.Invalid("park reason")
	}
	cmd := state.Command{ID: id, Kind: "Park", Subject: claim.PodUID, Expected: expected, Value: struct {
		Claim  model.Claim
		Reason string
	}{claim, reason}}
	return q.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		row, err := Current(w, claim, now)
		if err != nil {
			return err
		}
		ParkEntry(&row, reason, now, q.Policy)
		w.Queue[row.PodUID] = row
		event.Reason = reason
		return nil
	})
}

func ParkEntry(row *model.QueueEntry, reason string, now time.Time, policy Policy) {
	row.Failures = min(row.Failures+1, 64)
	delay := policy.Backoff
	for i := 1; i < row.Failures && delay < policy.MaxBackoff; i++ {
		delay = min(delay*2, policy.MaxBackoff)
	}
	row.LeaveClaim(model.Parked, reason)
	row.NotBefore = now.UTC().Add(delay)
}

func Wake(w *model.World, node *model.NodeRecord, namespace string, reason string) int {
	count := 0
	for uid, row := range w.Queue {
		if row.State != model.Parked {
			continue
		}
		pod := w.Pods[uid]
		if namespace != "" && namespace != pod.Namespace {
			continue
		}
		if node != nil && (!node.Eligible(pod) || !node.Allocatable.Fits(pod.Requests)) {
			continue
		}
		row.LeaveClaim(model.Admitted, reason)
		w.Queue[uid] = row
		count++
	}
	return count
}
