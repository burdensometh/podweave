package disruption

import (
	"cmp"
	"slices"

	"podweave/model"
	"podweave/topology"
)

func ready(w model.World, b model.Binding) bool {
	node := w.Nodes[b.NodeUID]
	return b.Ready && node.Ready && !node.Retired
}

// Matching returns the UIDs of budgets whose selector matches the pod.
func Matching(w model.World, pod model.PodSpec) map[string]bool {
	out := map[string]bool{}
	for _, budget := range w.PDBs {
		if budget.Matches(pod) {
			out[budget.UID] = true
		}
	}
	return out
}

// WakeBudgets retries pods parked for BudgetBlocked once a budget that
// actually blocked them may have become available. Only entries whose
// recorded blocking budgets intersect affected are re-planned, so budget
// or readiness changes unrelated to a pod's blockage never dequeue it
// early. A pod leaves PARKED only when a fresh plan from the current
// waterline can place it, and it keeps its submit sequence, so the wait
// order among peers is unchanged. A second report of the same mitigation
// finds the entry already admitted and produces no new attempt.
func WakeBudgets(w *model.World, namespace string, affected map[string]bool, reason string) int {
	count := 0
	for uid, row := range w.Queue {
		if row.State != model.Parked || row.Reason != "BudgetBlocked" {
			continue
		}
		pod := w.Pods[uid]
		if pod.Namespace != namespace || !intersects(row.BlockedBudgets, affected) {
			continue
		}
		if topology.Rank(*w, pod).Selected != nil {
			row.LeaveClaim(model.Admitted, reason)
			w.Queue[uid] = row
			count++
			continue
		}
		plan := Plan(*w, pod)
		if plan.Selected != nil {
			row.LeaveClaim(model.Admitted, reason)
			w.Queue[uid] = row
			count++
			continue
		}
		if plan.Reason == "BudgetBlocked" && !slices.Equal(row.BlockedBudgets, plan.BlockedBy) {
			row.BlockedBudgets = slices.Clone(plan.BlockedBy)
			w.Queue[uid] = row
		}
	}
	return count
}

func intersects(recorded []string, affected map[string]bool) bool {
	for _, uid := range recorded {
		if affected[uid] {
			return true
		}
	}
	return false
}

type Population struct {
	budgets []model.PDB
	counts  map[string]model.BudgetCheck
	byPod   map[string][]string
}

func Count(w model.World) Population {
	p := Population{counts: make(map[string]model.BudgetCheck, len(w.PDBs)), byPod: map[string][]string{}}
	for _, budget := range w.PDBs {
		p.budgets = append(p.budgets, budget)
		p.counts[budget.UID] = model.BudgetCheck{UID: budget.UID, Version: budget.ResourceVersion, MinAvailable: budget.MinAvailable}
	}
	slices.SortFunc(p.budgets, func(a, b model.PDB) int { return cmp.Compare(a.UID, b.UID) })
	held := make(map[string]bool)
	for _, eviction := range w.Evictions {
		if eviction.State == model.EvictionAccepted {
			held[eviction.PodUID] = true
		}
	}
	for uid, binding := range w.Bindings {
		if !ready(w, binding) {
			continue
		}
		pod := w.Pods[uid]
		for _, budget := range p.budgets {
			if !budget.Matches(pod) {
				continue
			}
			current := p.counts[budget.UID]
			current.Ready++
			if held[uid] {
				current.Held++
			} else {
				p.byPod[uid] = append(p.byPod[uid], budget.UID)
			}
			p.counts[budget.UID] = current
		}
	}
	return p
}

func (p Population) Current() []model.BudgetCheck {
	out := make([]model.BudgetCheck, 0, len(p.budgets))
	for _, b := range p.budgets {
		out = append(out, p.counts[b.UID])
	}
	return out
}

func (p Population) Evict(victims []string) ([]model.BudgetCheck, []string) {
	additions := make(map[string]int)
	seen := make(map[string]bool)
	for _, uid := range victims {
		if seen[uid] {
			continue
		}
		seen[uid] = true
		for _, budgetUID := range p.byPod[uid] {
			additions[budgetUID]++
		}
	}
	checked := []model.BudgetCheck{}
	blocked := []string{}
	for _, budget := range p.budgets {
		add := additions[budget.UID]
		if add == 0 {
			continue
		}
		row := p.counts[budget.UID]
		row.New = add
		checked = append(checked, row)
		if !row.Allows() {
			blocked = append(blocked, row.UID)
		}
	}
	return checked, blocked
}
