package queue

import (
	"cmp"
	"slices"
	"time"

	"podweave/model"
)

// slotLedger is a point-in-time view of which home slots are occupied by live
// claims. Expired claims hold no slot: their leases have lapsed and the slot is
// available again even before the row is re-claimed.
type slotLedger struct {
	// home[ns] counts live claims running on ns's own home slots.
	home map[string]int
	// lent[ns] counts live claims from other namespaces occupying ns's slots.
	lent map[string]int
}

func newSlotLedger(w model.World, now time.Time) slotLedger {
	ledger := slotLedger{home: map[string]int{}, lent: map[string]int{}}
	for uid, q := range w.Queue {
		if q.State != model.Claimed || !now.Before(q.ExpiresAt) {
			continue
		}
		owner := w.Pods[uid].Namespace
		if q.SlotLender != "" && q.SlotLender != owner {
			ledger.lent[q.SlotLender]++
		} else {
			ledger.home[owner]++
		}
	}
	return ledger
}

// freeHome reports unoccupied home slots of ns that are available to its own
// pods before any borrowing is considered.
func (l slotLedger) freeHome(policy Policy, ns string) int {
	return policy.Slots(ns) - l.home[ns] - l.lent[ns]
}

// reclaimable lists live borrowed claims running on lender's home slots. A
// namespace only ever recalls its own home slots.
func reclaimable(w model.World, lender string, now time.Time) []model.QueueEntry {
	var victims []model.QueueEntry
	for uid, q := range w.Queue {
		if q.State != model.Claimed || !now.Before(q.ExpiresAt) || q.SlotLender != lender {
			continue
		}
		if w.Pods[uid].Namespace == lender {
			continue
		}
		victims = append(victims, q)
	}
	// Recall the least urgent attempt first: lowest priority, then the order in
	// which it was submitted, then a stable pod UID tiebreak.
	slices.SortFunc(victims, func(a, b model.QueueEntry) int {
		if order := cmp.Compare(w.Pods[a.PodUID].Priority, w.Pods[b.PodUID].Priority); order != 0 {
			return order
		}
		if order := cmp.Compare(a.SubmitSequence, b.SubmitSequence); order != 0 {
			return order
		}
		return cmp.Compare(a.PodUID, b.PodUID)
	})
	return victims
}

// idleLenders returns borrowing-enabled namespaces that currently hold an
// unoccupied home slot, in a deterministic order. Only listed namespaces can
// lend, so non-borrowing namespaces keep their idle slots to themselves.
func (l slotLedger) idleLenders(w model.World, policy Policy) []string {
	var lenders []string
	for _, ns := range policy.BorrowingNamespaces {
		if l.freeHome(policy, ns) > 0 {
			lenders = append(lenders, ns)
		}
	}
	slices.Sort(lenders)
	return lenders
}

// claimDecision describes what the next Claim transaction should do.
type claimDecision struct {
	entry   model.QueueEntry
	lender  string // empty: occupy the pod's own home slot; otherwise borrow it
	reclaim *model.QueueEntry
}

// planClaim mirrors the eligibility filter of the former nextEntry scan and
// adds slot accounting: own free slot first, reclaim a lent slot second, and
// only then borrow an idle slot from another borrowing-enabled namespace.
func planClaim(w *model.World, policy Policy, now time.Time) (claimDecision, bool) {
	ledger := newSlotLedger(*w, now)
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
		if ledger.freeHome(policy, ns) > 0 {
			return claimDecision{entry: q}, true
		}
		// A namespace that owns slots gets them back before anyone can borrow:
		// a runnable local pod recalls a home slot held by a foreign attempt.
		if policy.Slots(ns) > 0 && ledger.lent[ns] > 0 {
			victims := reclaimable(*w, ns, now)
			if len(victims) > 0 {
				victim := victims[0]
				return claimDecision{entry: q, reclaim: &victim}, true
			}
		}
		// Otherwise a borrowing-enabled pod may use an idle slot of a peer.
		if policy.borrowing(ns) {
			if lenders := ledger.idleLenders(*w, policy); len(lenders) > 0 {
				return claimDecision{entry: q, lender: lenders[0]}, true
			}
		}
	}
	return claimDecision{}, false
}
