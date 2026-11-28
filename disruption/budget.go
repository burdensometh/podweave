package disruption

import (
	"cmp"
	"slices"
	"time"

	"podweave/model"
)

func ready(w model.World, b model.Binding, now time.Time) bool {
	node := w.Nodes[b.NodeUID]
	return b.Ready && node.HealthyAt(now)
}

type Population struct {
	budgets []model.PDB
	counts  map[string]model.BudgetCheck
	byPod   map[string][]string
}

func Count(w model.World) Population {
	return CountAt(w, time.Now().UTC())
}

func CountAt(w model.World, now time.Time) Population {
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
		if !ready(w, binding, now) {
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
