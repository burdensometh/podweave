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
	Lease          time.Duration  `json:"lease"`
	Backoff        time.Duration  `json:"backoff"`
	MaxBackoff     time.Duration  `json:"maxBackoff"`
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
	return nil
}

func (p Policy) Slots(namespace string) int {
	if n, found := p.NamespaceSlots[namespace]; found {
		return n
	}
	return p.DefaultSlots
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

func nextEntry(w *model.World, policy Policy, now time.Time) (model.QueueEntry, bool) {
	busy := make(map[string]int)
	for _, q := range w.Queue {
		if q.State == model.Claimed && now.Before(q.ExpiresAt) {
			busy[w.Pods[q.PodUID].Namespace]++
		}
	}
	for _, q := range Ordered(*w) {
		switch q.State {
		case model.Admitted:
		case model.Parked:
			if now.Before(q.NotBefore) {
				continue
			}
		case model.Claimed:
			if now.Before(q.ExpiresAt) {
				continue
			}
		default:
			continue
		}
		ns := w.Pods[q.PodUID].Namespace
		if busy[ns] < policy.Slots(ns) {
			return q, true
		}
	}
	return model.QueueEntry{}, false
}

func (q Queue) ClaimNext(ctx context.Context, id, owner string, now time.Time) (model.Claim, state.Result, error) {
	if !model.Token(owner) || now.IsZero() {
		return model.Claim{}, state.Result{}, model.Invalid("claim owner or time")
	}
	cmd := state.Command{ID: id, Kind: "Claim", Subject: owner}
	var claim model.Claim
	result, err := q.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		next, ok := nextEntry(w, q.Policy, now)
		if !ok {
			return model.ErrNoChange
		}
		if next.Attempt == ^uint64(0) {
			return model.Invalid("attempt counter exhausted")
		}
		next.Attempt++
		next.LeaveClaim(model.Claimed, "SchedulerClaimed")
		next.ClaimOwner = owner
		next.ExpiresAt = now.UTC().Add(q.Policy.Lease)
		next.ClaimVersion = w.Version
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

// WakeStats reports the effect of a wake pass. Woken is the number of PARKED
// entries moved to ADMITTED. Checks counts how many parked rows were tested
// against a concrete node's lifecycle, taints and capacity; it is the cost the
// parked index is meant to shrink, and is zero for namespace-only wakes.
type WakeStats struct {
	Woken  int
	Checks int
}

// wakeRow decides one parked row. It counts a check whenever a concrete node
// must be evaluated, whether the row is woken or rejected, matching the
// full-scan baseline's notion of eligibility work.
func wakeRow(w *model.World, uid string, node *model.NodeRecord, namespace, reason string) WakeStats {
	row := w.Queue[uid]
	if row.State != model.Parked {
		return WakeStats{}
	}
	pod := w.Pods[uid]
	if namespace != "" && namespace != pod.Namespace {
		return WakeStats{}
	}
	checks := 0
	if node != nil {
		if !node.Eligible(pod) || !node.Allocatable.Fits(pod.Requests) {
			return WakeStats{Checks: 1}
		}
		checks = 1
	}
	row.LeaveClaim(model.Admitted, reason)
	w.Queue[uid] = row
	return WakeStats{Woken: 1, Checks: checks}
}

// wakeScan is the reference implementation: it examines every queue entry.
func wakeScan(w *model.World, node *model.NodeRecord, namespace, reason string) WakeStats {
	var stats WakeStats
	for uid := range w.Queue {
		stats.add(wakeRow(w, uid, node, namespace, reason))
	}
	return stats
}

// wakeIndexed examines only the parked rows the index associates with this
// node. The candidate list is a superset of the rows the node can accept, so
// per-row checks remain identical to the scan.
func wakeIndexed(w *model.World, uids []string, node *model.NodeRecord, namespace, reason string) WakeStats {
	var stats WakeStats
	for _, uid := range uids {
		stats.add(wakeRow(w, uid, node, namespace, reason))
	}
	return stats
}

func (s *WakeStats) add(other WakeStats) {
	s.Woken += other.Woken
	s.Checks += other.Checks
}

// Wake moves eligible PARKED entries to ADMITTED. When the world carries a
// parked index and a concrete node is given, only indexed candidates are
// inspected; otherwise it falls back to the full scan. The woken set, reasons
// and subsequent re-claim order are identical either way.
func Wake(w *model.World, node *model.NodeRecord, namespace string, reason string) int {
	return WakeReport(w, node, namespace, reason).Woken
}

// WakeReport is Wake with cost accounting for benchmarks and tests.
func WakeReport(w *model.World, node *model.NodeRecord, namespace string, reason string) WakeStats {
	if node != nil {
		if uids, indexed := w.ParkedCandidates(node); indexed {
			return wakeIndexed(w, uids, node, namespace, reason)
		}
	}
	return wakeScan(w, node, namespace, reason)
}
