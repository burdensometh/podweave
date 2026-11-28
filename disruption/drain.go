package disruption

import (
	"cmp"
	"context"
	"slices"
	"time"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
)

type DrainRequest struct {
	NodeUID     string `json:"nodeUid"`
	NodeVersion uint64 `json:"nodeVersion"`
}

type DrainAbortRequest struct {
	NodeUID    string `json:"nodeUid"`
	Generation uint64 `json:"generation"`
}

func (p Planner) StartDrain(ctx context.Context, op string, request DrainRequest, now time.Time) (state.Result, error) {
	return p.Store.Commit(ctx, state.Command{ID: op, Kind: "DrainStarted", Subject: request.NodeUID, Value: request},
		func(w *model.World, event *model.Event) error {
			node, exists := w.Nodes[request.NodeUID]
			if !exists {
				return model.ErrNotFound
			}
			if node.ResourceVersion != request.NodeVersion || node.Retired {
				return model.Conflict("node version or lifecycle changed")
			}
			if previous, found := w.Drains[node.UID]; found {
				if previous.Phase != model.DrainAborted && previous.Phase != model.DrainCompleted {
					return model.Conflict("an active drain generation already owns the node")
				}
				w.DrainHistory[node.UID] = append(w.DrainHistory[node.UID], model.DrainHistoryEntry{
					NodeUID: node.UID, Generation: previous.Generation, Phase: previous.Phase,
					StartOperation: previous.Operation, CordonVersion: previous.CordonVersion,
					AbortOperation: previous.AbortOperation, AbortVersion: previous.AbortVersion,
					Evictions: slices.Clone(previous.Evictions),
				})
			} else if node.CordonVersion != 0 {
				return model.Conflict("node version or lifecycle changed")
			}
			if n, active := w.ActiveNomination(node.UID); active {
				CancelIn(w, n, "NodeCordoned", now, p.Policy)
			}
			generation := uint64(1)
			if previous, found := w.Drains[node.UID]; found {
				generation = previous.Generation + 1
			}
			node.ResourceVersion, node.CordonVersion = w.Version, w.Version
			w.Nodes[node.UID] = node
			w.Drains[node.UID] = model.Drain{
				NodeUID: node.UID, Generation: generation, Operation: op, ResourceVersion: w.Version,
				CordonVersion: w.Version, Phase: model.DrainEvicting,
			}
			event.Reason = "NodeCordoned"
			return nil
		})
}

func (p Planner) AbortDrain(ctx context.Context, op string, request DrainAbortRequest) (state.Result, error) {
	cmd := state.Command{ID: op, Kind: "DrainAborted", Subject: request.NodeUID, Value: request}
	return p.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		node, exists := w.Nodes[request.NodeUID]
		if !exists {
			return model.ErrNotFound
		}
		d, found := w.Drains[node.UID]
		if !found {
			return model.ErrNotFound
		}
		if d.Generation != request.Generation {
			return model.Conflict("drain generation no longer current")
		}
		if d.Phase == model.DrainCompleted || d.Phase == model.DrainAborted || node.Retired {
			return model.Conflict("drain cannot be aborted in its current phase")
		}
		for _, id := range d.Evictions {
			r := w.Evictions[id]
			if r.State == model.EvictionAccepted && r.DispatchedVersion == 0 {
				r.State = model.EvictionCancelled
				r.FinishedVersion = w.Version
				w.Evictions[id] = r
			}
		}
		node.CordonVersion = 0
		node.ResourceVersion = w.Version
		w.Nodes[node.UID] = node
		d.Phase, d.AbortOperation, d.AbortVersion, d.ResourceVersion = model.DrainAborted, op, w.Version, w.Version
		d.BlockedBy = nil
		w.Drains[node.UID] = d
		queue.Wake(w, &node, "", "DrainAborted")
		event.Reason = "DrainAborted"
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
		if d.Phase == model.DrainAborted {
			return model.Conflict("drain generation was aborted")
		}
		residents := Residents(*w, node)
		if len(residents) == 0 {
			return saveDrain(w, event, d, model.DrainCompleted, nil)
		}
		budgets := Count(*w)
		var blocked []string
		var pending bool
		for _, resident := range residents {
			if _, exists := w.PendingEviction(resident.PodUID); exists {
				pending = true
				continue
			}
			checks, rejected := budgets.Evict([]string{resident.PodUID})
			if len(rejected) > 0 {
				blocked = append(blocked, rejected...)
				continue
			}
			id, err := receiptID(op, 0)
			if err != nil {
				return err
			}
			Evict(w, id, op, resident, checks, "", node)
			d.Evictions = append(d.Evictions, id)
			d.Phase, d.BlockedBy, d.ResourceVersion = model.DrainWaiting, nil, w.Version
			w.Drains[node] = d
			event.Reason = "EvictionAccepted"
			return nil
		}
		slices.Sort(blocked)
		blocked = slices.Compact(blocked)
		if len(blocked) > 0 {
			return saveDrain(w, event, d, model.DrainBlocked, blocked)
		}
		if pending {
			return saveDrain(w, event, d, model.DrainWaiting, nil)
		}
		return model.ErrNoChange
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
