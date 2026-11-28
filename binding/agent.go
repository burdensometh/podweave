package binding

import (
	"context"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
)

func (b Binder) Confirm(ctx context.Context, op string, report model.AgentEvent) (state.Result, error) {
	if !model.Token(report.NodeUID) || !model.Token(report.PodUID) || report.BindingVersion == 0 ||
		report.Terminated && report.Ready || report.EvictionID != "" && (!model.Token(report.EvictionID) || !report.Terminated) ||
		report.Terminated && report.ExpectedReadyVersion != 0 {
		return state.Result{}, model.Invalid("agent report identity or terminal status")
	}
	if report.Terminated {
		return b.ApplyTermination(ctx, op, report)
	}
	return b.Store.Commit(ctx, state.Command{ID: op, Kind: "ReadinessObserved", Subject: report.PodUID, Value: report},
		func(w *model.World, event *model.Event) error {
			current, err := liveRecord(w, report)
			if err != nil {
				return err
			}
			if current.ReadyVersion != report.ExpectedReadyVersion {
				return model.Conflict("readiness version changed")
			}
			if current.Ready == report.Ready {
				return model.ErrNoChange
			}
			if report.Ready && w.Nodes[current.NodeUID].Retired {
				return model.Conflict("retired node cannot acknowledge readiness")
			}
			current.Ready, current.ReadyVersion = report.Ready, w.Version
			w.Bindings[report.PodUID] = current
			pod := w.Pods[report.PodUID]
			if report.Ready {
				queue.Wake(w, nil, pod.Namespace, "ReadinessChanged")
				event.Reason = "Ready"
			} else {
				event.Reason = "Unready"
			}
			return nil
		})
}

func liveRecord(w *model.World, report model.AgentEvent) (model.Binding, error) {
	b, found := w.Bindings[report.PodUID]
	if !found {
		return model.Binding{}, model.ErrNotFound
	}
	if b.NodeUID != report.NodeUID || b.ResourceVersion != report.BindingVersion {
		return model.Binding{}, model.Conflict("report is for a different binding or node")
	}
	return b, nil
}

func (b Binder) ApplyTermination(ctx context.Context, op string, report model.AgentEvent) (state.Result, error) {
	if !report.Terminated || report.Ready || report.ExpectedReadyVersion != 0 || report.BindingVersion == 0 ||
		!model.Token(report.PodUID) || !model.Token(report.NodeUID) || report.EvictionID != "" && !model.Token(report.EvictionID) {
		return state.Result{}, model.Invalid("termination report identity")
	}
	return b.Store.Commit(ctx, state.Command{ID: op, Kind: "TerminationObserved", Subject: report.PodUID, Value: report},
		func(w *model.World, event *model.Event) error {
			if report.EvictionID != "" {
				old, exists := w.Evictions[report.EvictionID]
				if !exists {
					return model.ErrNotFound
				}
				if old.PodUID != report.PodUID || old.NodeUID != report.NodeUID || old.BindingVersion != report.BindingVersion {
					return model.Conflict("termination does not own receipt")
				}
				if old.State == model.EvictionTerminated {
					return model.ErrNoChange
				}
			}
			current, err := liveRecord(w, report)
			if err != nil {
				return err
			}
			receipt, exists := w.PendingEviction(report.PodUID)
			if exists {
				if receipt.ID != report.EvictionID || receipt.DispatchedVersion == 0 {
					return model.Conflict("termination requires dispatched eviction receipt")
				}
				receipt.State, receipt.FinishedVersion = model.EvictionTerminated, w.Version
				w.Evictions[receipt.ID] = receipt
			} else if report.EvictionID != "" {
				if w.Evictions[report.EvictionID].State != model.EvictionWithdrawn {
					return model.Conflict("eviction is no longer active")
				}
				// The reservation was superseded after dispatch: the withdrawn
				// receipt keeps its terminal state and the late report only
				// settles the old node's accounting below.
			}
			delete(w.Bindings, report.PodUID)
			pod := w.Pods[report.PodUID]
			pod.Terminated, pod.ResourceVersion = true, w.Version
			w.Pods[pod.UID] = pod
			row := w.Queue[pod.UID]
			row.PodVersion = w.Version
			row.LeaveClaim(model.Finished, "TerminationObserved")
			w.Queue[pod.UID] = row
			if plan, active := w.ActiveNomination(current.NodeUID); active && receipt.NominationID == plan.ID {
				plan.Held = plan.Held.Add(current.Requests).Min(plan.Requests)
				plan.ResourceVersion = w.Version
				w.Nominations[plan.PodUID] = plan
			}
			node := w.Nodes[current.NodeUID]
			queue.Wake(w, &node, "", "CapacityReleased")
			event.Reason = "CapacityReleased"
			return nil
		})
}
