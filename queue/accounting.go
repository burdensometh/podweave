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
}

func Accounting(w model.World, policy Policy, now time.Time) []NamespaceUsage {
	namespaces := make(map[string]NamespaceUsage)
	for namespace, slots := range policy.NamespaceSlots {
		namespaces[namespace] = NamespaceUsage{Namespace: namespace, MaxClaims: slots}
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
	for _, row := range namespaces {
		out = append(out, row)
	}
	slices.SortFunc(out, func(a, b NamespaceUsage) int { return cmp.Compare(a.Namespace, b.Namespace) })
	return out
}
