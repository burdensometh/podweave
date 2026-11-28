package binding

import (
	"cmp"
	"slices"

	"podweave/model"
)

type ReceiptOutcome struct {
	ID               string          `json:"id"`
	PodUID           string          `json:"podUid"`
	NodeUID          string          `json:"nodeUid"`
	BindingVersion   uint64          `json:"bindingVersion"`
	Accepted         model.Event     `json:"accepted"`
	Dispatched       *model.Event    `json:"dispatched,omitempty"`
	Finished         *model.Event    `json:"finished,omitempty"`
	Budgets          []BudgetOutcome `json:"budgets"`
	State            string          `json:"state"`
	Initiator        string          `json:"initiator"`
	CapacityReleased bool            `json:"capacityReleased"`
}

type BudgetOutcome struct {
	UID             string `json:"uid"`
	ResourceVersion uint64 `json:"resourceVersion"`
	ReadyBefore     int    `json:"readyBefore"`
	HeldBefore      int    `json:"heldBefore"`
	Requested       int    `json:"requested"`
	Projected       int    `json:"projected"`
	Floor           int    `json:"floor"`
}

func ExplainEviction(w model.World, id string) (ReceiptOutcome, error) {
	r, exists := w.Evictions[id]
	if !exists {
		return ReceiptOutcome{}, model.ErrNotFound
	}
	accepted, exists := w.Operations[r.Operation]
	if !exists || accepted.Event.Version != r.AcceptedVersion {
		return ReceiptOutcome{}, model.Conflict("receipts have no matching acceptance")
	}
	ev := ReceiptOutcome{
		ID: id, PodUID: r.PodUID, NodeUID: r.NodeUID, BindingVersion: r.BindingVersion, Accepted: accepted.Event,
		State: r.State, Budgets: []BudgetOutcome{},
	}
	switch {
	case r.NominationID != "":
		if accepted.Event.Kind != "NominationAccepted" || accepted.Event.Operation != r.NominationID {
			return ReceiptOutcome{}, model.Conflict("receipt does not name its nomination acceptance")
		}
		ev.Initiator = r.NominationID
	case r.DrainNode != "":
		drain, exists := w.Drains[r.DrainNode]
		if exists && slices.Contains(drain.Evictions, id) {
			if accepted.Event.Kind != "DrainAdvanced" || accepted.Event.Subject != drain.NodeUID ||
				drain.CordonVersion >= r.AcceptedVersion {
				return ReceiptOutcome{}, model.Conflict("receipt does not name an active drain at acceptance")
			}
			ev.Initiator = drain.Operation
		} else {
			var archived model.DrainHistoryEntry
			for _, h := range w.DrainHistory[r.DrainNode] {
				if slices.Contains(h.Evictions, id) {
					archived = h
					break
				}
			}
			if archived.StartOperation == "" || accepted.Event.Kind != "DrainAdvanced" ||
				accepted.Event.Subject != r.DrainNode || archived.CordonVersion >= r.AcceptedVersion {
				return ReceiptOutcome{}, model.Conflict("receipt does not name a recorded drain generation")
			}
			if archived.Phase == model.DrainAborted && r.AcceptedVersion >= archived.AbortVersion {
				return ReceiptOutcome{}, model.Conflict("receipt postdates the aborted drain generation")
			}
			ev.Initiator = archived.StartOperation
		}
	default:
		return ReceiptOutcome{}, model.Invalid("eviction provenance is missing")
	}
	for _, entry := range w.Operations {
		event := entry.Event
		if r.DispatchedVersion != 0 && event.Version == r.DispatchedVersion {
			ev.Dispatched = &event
		}
		if r.FinishedVersion != 0 && event.Version == r.FinishedVersion {
			ev.Finished = &event
		}
	}
	if r.DispatchedVersion != 0 && (ev.Dispatched == nil || ev.Dispatched.Kind != "EvictionDispatched" || ev.Dispatched.Subject != r.NodeUID ||
		ev.Dispatched.Reason != "Dispatched:"+r.ID) {
		return ReceiptOutcome{}, model.Conflict("receipt dispatch cannot be matched")
	}
	if r.FinishedVersion != 0 && ev.Finished == nil {
		return ReceiptOutcome{}, model.Conflict("receipt terminal event missing")
	}
	if r.State == model.EvictionTerminated {
		if ev.Finished == nil || ev.Finished.Kind != "TerminationObserved" || ev.Finished.Subject != r.PodUID {
			return ReceiptOutcome{}, model.Conflict("receipt termination cannot be matched")
		}
		ev.CapacityReleased = true
	}
	for _, row := range r.Budgets {
		if !row.Allows() {
			return ReceiptOutcome{}, model.Conflict("budget proof does not authorize eviction")
		}
		ev.Budgets = append(ev.Budgets, BudgetOutcome{
			UID: row.UID, ResourceVersion: row.Version, ReadyBefore: row.Ready, HeldBefore: row.Held, Requested: row.New,
			Projected: row.Ready - row.Held - row.New, Floor: row.MinAvailable,
		})
	}
	slices.SortFunc(ev.Budgets, func(a, b BudgetOutcome) int { return cmp.Compare(a.UID, b.UID) })
	return ev, nil
}
