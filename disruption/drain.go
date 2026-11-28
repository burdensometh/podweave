package disruption

import (
	"cmp"
	"context"
	"slices"
	"time"

	"podweave/model"
	"podweave/state"
)

type DrainRequest struct {
	NodeUID     string `json:"nodeUid"`
	NodeVersion uint64 `json:"nodeVersion"`
}

func (p Planner) StartDrain(ctx context.Context, op string, request DrainRequest, now time.Time) (state.Result, error) {
	return p.Store.Commit(ctx, state.Command{ID: op, Kind: "DrainStarted", Subject: request.NodeUID, Value: request},
		func(w *model.World, event *model.Event) error {
			node, exists := w.Nodes[request.NodeUID]
			if !exists {
				return model.ErrNotFound
			}
			if node.ResourceVersion != request.NodeVersion || node.Retired || node.CordonVersion != 0 {
				return model.Conflict("node version or lifecycle changed")
			}
			if n, active := w.ActiveNomination(node.UID); active {
				CancelIn(w, n, "NodeCordoned", now, p.Policy)
			}
			node.ResourceVersion, node.CordonVersion = w.Version, w.Version
			w.Nodes[node.UID] = node
			w.Drains[node.UID] = model.Drain{
				NodeUID: node.UID, Operation: op, ResourceVersion: w.Version, CordonVersion: w.Version, Phase: model.DrainEvicting,
			}
			event.Reason = "NodeCordoned"
			return nil
		})
}

func Residents(w model.World, node string) []model.Binding {
	bindings := []model.Binding{}
	for _, b := range w.Bindings {
		if b.NodeUID == node {
			bindings = append(bindings, b)
		}
	}
	slices.SortFunc(bindings, func(a, b model.Binding) int {
		if seq := cmp.Compare(a.ResourceVersion, b.ResourceVersion); seq != 0 {
			return seq
		}
		return cmp.Compare(a.PodUID, b.PodUID)
	})
	return bindings
}

// DrainBatch returns the next batch of residents that still need an eviction:
// pending evictions stay in flight and never receive a second receipt.
func DrainBatch(w model.World, node string) []model.Binding {
	batch := make([]model.Binding, 0, RelocationBatchLimit)
	for _, resident := range Residents(w, node) {
		if _, exists := w.PendingEviction(resident.PodUID); exists {
			continue
		}
		batch = append(batch, resident)
		if len(batch) == RelocationBatchLimit {
			break
		}
	}
	return batch
}

func (p Planner) AdvanceDrain(ctx context.Context, op, node string, expected uint64) (state.Result, error) {
	cmd := state.Command{ID: op, Kind: "DrainAdvanced", Subject: node, Expected: &expected}
	return p.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		d, found := w.Drains[node]
		if !found {
			return model.ErrNotFound
		}
		if d.Phase == model.DrainCompleted {
			return model.ErrNoChange
		}
		if len(Residents(*w, node)) == 0 {
			return saveDrain(w, event, d, model.DrainCompleted, nil)
		}
		// The head resident may already have an in-flight eviction; let it run.
		residents := Residents(*w, node)
		if _, pending := w.PendingEviction(residents[0].PodUID); pending {
			return saveDrain(w, event, d, model.DrainWaiting, nil)
		}
		batch := DrainBatch(*w, node)
		// Admission always recomputes against the latest world. The read-only
		// plan is re-derived inside the write lock so a stale plan can never
		// authorize an eviction whose landing disappeared. Every hard
		// condition and budget is validated for the whole batch together:
		// one missing landing parks the entire batch with no new eviction.
		plan, err := PlanRelocation(*w, node, batch)
		if err != nil {
			return err
		}
		for _, assignment := range plan.Assignments {
			if assignment.NodeUID == "" {
				return saveDrain(w, event, d, model.DrainWaiting, nil)
			}
		}
		if len(plan.BlockedBy) > 0 {
			return saveDrain(w, event, d, model.DrainBlocked, slices.Clone(plan.BlockedBy))
		}
		// The joint gate passed. Recompute the head resident's own budget
		// evidence so its receipt only asserts this actual eviction, while the
		// batch-wide authorization above already covered every PDB jointly.
		head := residents[0]
		checks, rejected := Count(*w).Evict([]string{head.PodUID})
		if len(rejected) > 0 {
			slices.Sort(rejected)
			return saveDrain(w, event, d, model.DrainBlocked, slices.Compact(rejected))
		}
		id, err := receiptID(op, 0)
		if err != nil {
			return err
		}
		Evict(w, id, op, head, checks, "", node)
		d.Evictions = append(d.Evictions, id)
		d.Phase, d.BlockedBy, d.ResourceVersion = model.DrainWaiting, nil, w.Version
		w.Drains[node] = d
		event.Reason = "EvictionAccepted"
		return nil
	})
}

func saveDrain(w *model.World, event *model.Event, d model.Drain, phase string, blocked []string) error {
	if d.Phase == phase && slices.Equal(d.BlockedBy, blocked) {
		return model.ErrNoChange
	}
	d.Phase, d.BlockedBy, d.ResourceVersion = phase, blocked, w.Version
	w.Drains[d.NodeUID] = d
	event.Reason = phase
	return nil
}
