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
	key := ""
	if p.Gang != nil {
		key = model.GangKey(p.Namespace, p.Gang.Name)
	}
	if current, exists := w.Queue[p.UID]; exists {
		if current.State == model.Bound || current.State == model.Nominated || current.State == model.Finished {
			return model.Conflict("cannot re-admit owned or finished pod")
		}
		current.PodVersion = p.ResourceVersion
		current.Gang = key
		current.LeaveClaim(model.Admitted, "PodUpdated")
		current.Failures = 0
		w.Queue[p.UID] = current
		return nil
	}
	w.Queue[p.UID] = model.QueueEntry{
		PodUID: p.UID, PodVersion: p.ResourceVersion, SubmitSequence: w.Version, State: model.Admitted, Reason: "PodSubmitted", Gang: key,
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

// Unit is one scheduling decision: a single pod, or an entire gang claimed and
// tracked together so the group can never be observed half-placed.
type Unit struct {
	Gang  model.GangClaim `json:"gang,omitempty"`
	Claim model.Claim     `json:"claim,omitempty"`
}

func (u Unit) IsGang() bool { return u.Gang.Key != "" }

func (u Unit) Pods() []string {
	if u.IsGang() {
		pods := make([]string, 0, len(u.Gang.Pods))
		for _, claim := range u.Gang.Pods {
			pods = append(pods, claim.PodUID)
		}
		return pods
	}
	if u.Claim.PodUID == "" {
		return nil
	}
	return []string{u.Claim.PodUID}
}

type unitHead struct {
	gang     string
	pods     []string
	size     int
	priority int
	sequence uint64
	uid      string
}

func gangClaimable(w *model.World, head unitHead, now time.Time) bool {
	if head.gang == "" || len(head.pods) != head.size {
		return false
	}
	for _, uid := range head.pods {
		row := w.Queue[uid]
		switch row.State {
		case model.Admitted:
		case model.Parked:
			if now.Before(row.NotBefore) {
				return false
			}
		case model.Claimed:
			if now.Before(row.ExpiresAt) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// busyUnits counts concurrently claimed entries per namespace. A gang's members
// each draw one place from the namespace's existing attempt quota, exactly as an
// ordinary claimed pod does, so a group never bypasses that limit.
func busyUnits(w *model.World, now time.Time) map[string]int {
	busy := map[string]int{}
	for _, row := range w.Queue {
		if row.State == model.Claimed && now.Before(row.ExpiresAt) {
			busy[w.Pods[row.PodUID].Namespace]++
		}
	}
	return busy
}

func unitHeads(w *model.World) []unitHead {
	heads := []unitHead{}
	inGang := map[string]bool{}
	for _, group := range w.Gangs() {
		head := unitHead{gang: group.Key, pods: group.Pods, size: group.Size, priority: group.Priority, uid: group.Pods[0]}
		head.sequence = w.Queue[group.Pods[0]].SubmitSequence
		for _, uid := range group.Pods {
			inGang[uid] = true
			if seq := w.Queue[uid].SubmitSequence; seq < head.sequence {
				head.sequence = seq
			}
		}
		heads = append(heads, head)
	}
	for uid, row := range w.Queue {
		if inGang[uid] {
			continue
		}
		heads = append(heads, unitHead{pods: []string{uid}, priority: w.Pods[uid].Priority, sequence: row.SubmitSequence, uid: uid})
	}
	slices.SortFunc(heads, func(a, b unitHead) int {
		if order := cmp.Compare(b.priority, a.priority); order != 0 {
			return order
		}
		if order := cmp.Compare(a.sequence, b.sequence); order != 0 {
			return order
		}
		return cmp.Compare(a.uid, b.uid)
	})
	return heads
}

func selectUnit(w *model.World, policy Policy, now time.Time, singleton bool) (unitHead, bool) {
	busy := busyUnits(w, now)
	for _, head := range unitHeads(w) {
		if head.gang != "" {
			if singleton || !gangClaimable(w, head, now) {
				continue
			}
			ns := w.Pods[head.pods[0]].Namespace
			// Every member takes one place from the namespace's attempt quota.
			if busy[ns]+len(head.pods) <= policy.Slots(ns) {
				return head, true
			}
			continue
		}
		row := w.Queue[head.pods[0]]
		switch row.State {
		case model.Admitted:
		case model.Parked:
			if now.Before(row.NotBefore) {
				continue
			}
		case model.Claimed:
			if now.Before(row.ExpiresAt) {
				continue
			}
		default:
			continue
		}
		ns := w.Pods[row.PodUID].Namespace
		if busy[ns] < policy.Slots(ns) {
			return head, true
		}
	}
	return unitHead{}, false
}

func (q Queue) claim(ctx context.Context, id, owner string, now time.Time, singleton bool) (Unit, state.Result, error) {
	if !model.Token(owner) || now.IsZero() {
		return Unit{}, state.Result{}, model.Invalid("claim owner or time")
	}
	cmd := state.Command{ID: id, Kind: "ClaimUnit", Subject: owner}
	var unit Unit
	result, err := q.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		head, ok := selectUnit(w, q.Policy, now, singleton)
		if !ok {
			return model.ErrNoChange
		}
		if head.gang == "" {
			row := w.Queue[head.pods[0]]
			if row.Attempt == ^uint64(0) {
				return model.Invalid("attempt counter exhausted")
			}
			row.Attempt++
			row.LeaveClaim(model.Claimed, "SchedulerClaimed")
			row.ClaimOwner = owner
			row.ExpiresAt = now.UTC().Add(q.Policy.Lease)
			row.ClaimVersion = w.Version
			w.Queue[row.PodUID] = row
			event.Reason = row.PodUID
			unit.Claim = row.Claim()
			return nil
		}
		lead := w.Pods[head.pods[0]]
		gang := model.GangClaim{Key: head.gang, Namespace: lead.Namespace, Name: lead.Gang.Name, Size: head.size}
		for _, uid := range head.pods {
			row := w.Queue[uid]
			if row.Attempt == ^uint64(0) {
				return model.Invalid("attempt counter exhausted")
			}
			row.Attempt++
			row.LeaveClaim(model.Claimed, "SchedulerClaimed")
			row.ClaimOwner = owner
			row.ExpiresAt = now.UTC().Add(q.Policy.Lease)
			row.ClaimVersion = w.Version
			w.Queue[uid] = row
			gang.Pods = append(gang.Pods, row.Claim())
		}
		event.Reason = head.gang
		unit.Gang = gang
		return nil
	})
	if err != nil {
		return Unit{}, state.Result{}, err
	}
	if result.Duplicate {
		w, err := q.Store.Snapshot()
		if err != nil {
			return Unit{}, result, err
		}
		if gang, ok := GangClaimOf(&w, result.Event.Reason); ok {
			return Unit{Gang: gang}, result, nil
		}
		entry := w.Queue[result.Event.Reason]
		if entry.State != model.Claimed || entry.ClaimVersion != result.Event.Version {
			return Unit{}, result, model.ErrExpired
		}
		return Unit{Claim: entry.Claim()}, result, nil
	}
	return unit, result, nil
}

func (q Queue) ClaimNext(ctx context.Context, id, owner string, now time.Time) (model.Claim, state.Result, error) {
	unit, result, err := q.claim(ctx, id, owner, now, true)
	if err != nil {
		return model.Claim{}, result, err
	}
	if unit.IsGang() {
		return model.Claim{}, result, model.ErrNoChange
	}
	return unit.Claim, result, nil
}

// ClaimUnit claims the highest-priority admissible unit, which may be a whole
// gang. Every member records its own attempt against the namespace's quota.
func (q Queue) ClaimUnit(ctx context.Context, id, owner string, now time.Time) (Unit, state.Result, error) {
	return q.claim(ctx, id, owner, now, false)
}

// GangClaimOf rebuilds the live claim over a group from its already-claimed rows.
// It returns the claimed membership only; the scheduler compares that set against
// the current live group so a membership change is parked rather than half-bound.
func GangClaimOf(w *model.World, key string) (model.GangClaim, bool) {
	group, found := model.LiveGang(*w, key)
	if !found {
		return model.GangClaim{}, false
	}
	gang := model.GangClaim{Key: key, Namespace: group.Namespace, Name: group.Name, Size: group.Size}
	for _, uid := range group.Pods {
		row := w.Queue[uid]
		if row.State != model.Claimed || row.Gang != key {
			return model.GangClaim{}, false
		}
		gang.Pods = append(gang.Pods, row.Claim())
	}
	return gang, true
}

// CurrentGang verifies that every member of a group still holds the same claim.
func CurrentGang(w *model.World, gang model.GangClaim, now time.Time) error {
	if gang.Key == "" || len(gang.Pods) == 0 {
		return model.Invalid("gang claim identity")
	}
	for _, claim := range gang.Pods {
		if _, err := Current(w, claim, now); err != nil {
			return err
		}
		if w.Queue[claim.PodUID].Gang != gang.Key {
			return model.Conflict("claim is not a member of the gang")
		}
	}
	return nil
}

// ParkGang releases every member of a group back to the queue with one shared
// retry time, so a half group is never left claimable.
func (q Queue) ParkGang(ctx context.Context, id string, gang model.GangClaim, reason string, now time.Time, expected *uint64) (state.Result, error) {
	if !model.Token(reason) || gang.Key == "" {
		return state.Result{}, model.Invalid("gang park reason")
	}
	cmd := state.Command{ID: id, Kind: "ParkGang", Subject: gang.Key, Expected: expected, Value: struct {
		Gang   model.GangClaim
		Reason string
	}{gang, reason}}
	return q.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		if err := CurrentGang(w, gang, now); err != nil {
			return err
		}
		for _, claim := range gang.Pods {
			row := w.Queue[claim.PodUID]
			ParkEntry(&row, reason, now, q.Policy)
			w.Queue[claim.PodUID] = row
		}
		event.Reason = reason
		return nil
	})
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
