package queue

import (
	"cmp"
	"slices"
	"time"

	"podweave/model"
)

type NamespaceUsage struct {
	Namespace    string     `json:"namespace"`
	MaxClaims    int        `json:"maxClaims"`
	Claimed      int        `json:"claimed"`
	ClaimExpired int        `json:"claimExpired"`
	Admitted     int        `json:"admitted"`
	Parked       int        `json:"parked"`
	WaitUntil    *time.Time `json:"nextRetryAt,omitempty"`
	Nominated    int        `json:"nominated"`
	// HomeClaims counts live attempts from this namespace on its own slots.
	HomeClaims int `json:"homeClaims"`
	// Lent counts live foreign attempts occupying this namespace's home slots.
	Lent int `json:"lent"`
	// Borrowed counts this namespace's live attempts running on foreign slots.
	Borrowed int `json:"borrowed"`
	// IdleSlots is the number of unoccupied home slots at this watermark.
	IdleSlots int `json:"idleSlots"`
	// Borrowing reports whether the namespace participates in the shared pool.
	Borrowing bool `json:"borrowing"`
}

func Accounting(w model.World, policy Policy, now time.Time) []NamespaceUsage {
	namespaces := make(map[string]NamespaceUsage)
	for namespace, slots := range policy.NamespaceSlots {
		namespaces[namespace] = NamespaceUsage{Namespace: namespace, MaxClaims: slots}
	}
	ledger := newSlotLedger(w, now)
	borrowers := map[string]bool{}
	for _, ns := range policy.BorrowingNamespaces {
		borrowers[ns] = true
	}
	for uid, entry := range w.Queue {
		ns := w.Pods[uid].Namespace
		row, exists := namespaces[ns]
		if !exists {
			row = NamespaceUsage{Namespace: ns, MaxClaims: policy.Slots(ns)}
		}
		switch entry.State {
		case model.Claimed:
			if now.Before(entry.ExpiresAt) {
				row.Claimed++
			} else {
				row.ClaimExpired++
			}
		case model.Admitted:
			row.Admitted++
		case model.Parked:
			row.Parked++
			if row.WaitUntil == nil || entry.NotBefore.Before(*row.WaitUntil) {
				retry := entry.NotBefore
				row.WaitUntil = &retry
			}
		case model.Nominated:
			row.Nominated++
		}
		namespaces[ns] = row
	}
	out := make([]NamespaceUsage, 0, len(namespaces))
	for ns, row := range namespaces {
		row.Namespace = ns
		row.MaxClaims = policy.Slots(ns)
		row.HomeClaims = ledger.home[ns]
		row.Lent = ledger.lent[ns]
		row.Borrowed = borrowedFrom(w, ns, now)
		row.IdleSlots = ledger.freeHome(policy, ns)
		row.Borrowing = borrowers[ns]
		out = append(out, row)
	}
	slices.SortFunc(out, func(a, b NamespaceUsage) int { return cmp.Compare(a.Namespace, b.Namespace) })
	return out
}

func borrowedFrom(w model.World, namespace string, now time.Time) int {
	count := 0
	for uid, q := range w.Queue {
		if q.State == model.Claimed && now.Before(q.ExpiresAt) &&
			q.SlotLender != "" && w.Pods[uid].Namespace == namespace && q.SlotLender != namespace {
			count++
		}
	}
	return count
}
