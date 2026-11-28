package state

import (
	"fmt"

	"podweave/model"
)

// ValidateDelta checks monotonic changes while the old state is still visible.
// Checkpoints retain the resulting invariants even if earlier WAL frames compact.
func ValidateDelta(prior model.World, delta Delta, event model.Event) error {
	if event.Version != prior.Version+1 {
		return model.Conflict("delta sequence")
	}
	if err := inventoryDelta(prior, delta, event); err != nil {
		return err
	}
	if err := schedulingDelta(prior, delta, event); err != nil {
		return err
	}
	if err := disruptionDelta(prior, delta, event); err != nil {
		return err
	}
	return nil
}

func inventoryDelta(w model.World, d Delta, e model.Event) error {
	for uid, next := range d.Nodes {
		if next == nil || next.UID != uid || next.ResourceVersion != e.Version || uid != e.Subject {
			return model.Invalid("inventory node transaction identity")
		}
		old, exists := w.Nodes[uid]
		if exists && (old.Name != next.Name || old.Retired && !next.Retired || old.CordonVersion != 0 && next.CordonVersion != old.CordonVersion) {
			return model.Invalid("node generation identity moved backwards")
		}
		switch e.Kind {
		case "NodeApplied":
			if next.Retired || next.CordonVersion != old.CordonVersion {
				return model.Invalid("node observation changed scheduling lifecycle")
			}
		case "NodeRetired":
			if !exists || old.Retired || !next.Retired || next.CordonVersion == 0 {
				return model.Invalid("node retirement transition")
			}
		case "DrainStarted":
			if !exists || old.CordonVersion != 0 || next.CordonVersion != e.Version {
				return model.Invalid("node drain did not establish a cordon fence")
			}
		default:
			return model.Invalid("node change outside its command")
		}
	}
	for uid, next := range d.Pods {
		if next == nil || next.UID != uid || next.ResourceVersion != e.Version || uid != e.Subject {
			return model.Invalid("inventory pod transaction identity")
		}
		old, exists := w.Pods[uid]
		if exists && (old.Name != next.Name || old.Namespace != next.Namespace || old.Terminated) {
			return model.Invalid("pod generation identity moved backwards")
		}
		switch e.Kind {
		case "PodApplied":
			if next.Terminated {
				return model.Invalid("pod write terminated a resident")
			}
		case "TerminationObserved":
			if !exists || !next.Terminated || old.Requests != next.Requests {
				return model.Invalid("pod termination transition")
			}
			changed, added := d.Bindings[uid]
			if !added || changed != nil {
				return model.Invalid("pod termination lacks binding release")
			}
		default:
			return model.Invalid("pod change outside its command")
		}
	}
	for uid, next := range d.PDBs {
		if next == nil || next.UID != uid || next.ResourceVersion != e.Version || uid != e.Subject || e.Kind != "BudgetApplied" {
			return model.Invalid("budget transaction identity")
		}
		old, exists := w.PDBs[uid]
		if exists && (old.Name != next.Name || old.Namespace != next.Namespace) {
			return model.Invalid("budget scope changed")
		}
	}
	return nil
}

func schedulingDelta(w model.World, d Delta, e model.Event) error {
	for uid, next := range d.Queue {
		if next == nil || next.PodUID != uid {
			return model.Invalid("queue entries persist per pod UID")
		}
		old, exists := w.Queue[uid]
		if !exists {
			if e.Kind != "PodApplied" || e.Subject != uid || next.SubmitSequence != e.Version ||
				next.State != model.Admitted || next.Attempt != 0 {
				return model.Invalid("queue admission lacks a pod submission")
			}
			continue
		}
		if old.State == model.Finished || next.SubmitSequence != old.SubmitSequence ||
			next.PodVersion < old.PodVersion || next.Attempt < old.Attempt {
			return model.Invalid("queue cursor moved backwards")
		}
		switch {
		case next.Attempt != old.Attempt:
			if e.Kind != "Claim" && e.Kind != "ClaimUnit" || next.Attempt != old.Attempt+1 ||
				next.State != model.Claimed || next.ClaimVersion != e.Version || next.ClaimOwner == "" {
				return model.Invalid("attempt changed outside a claim")
			}
			if e.Kind == "ClaimUnit" && next.Gang != "" {
				if e.Reason != next.Gang {
					return model.Invalid("gang claim reason is not its group")
				}
			} else if e.Reason != uid {
				return model.Invalid("attempt changed outside a claim")
			}
		case next.State == model.Claimed:
			return model.Invalid("claimed row should change only at acquisition")
		case next.State == model.Parked && old.State == model.Claimed && e.Kind != "Park" && e.Kind != "ParkGang" &&
			e.Kind != "NominationCancelled":
			return model.Invalid("claim released outside its park")
		case next.State == model.Bound && e.Kind != "Bound" && e.Kind != "NominationBound" && e.Kind != "GangBound":
			return model.Invalid("queue finished claim without a binding")
		case next.State == model.Finished && e.Kind != "TerminationObserved":
			return model.Invalid("queue finished without termination")
		}
	}
	for uid, next := range d.Bindings {
		old, exists := w.Bindings[uid]
		switch {
		case next == nil:
			if !exists || e.Subject != uid || e.Kind != "TerminationObserved" {
				return model.Invalid("binding removal lacks termination")
			}
		case !exists:
			gangBound := e.Kind == "GangBound" && next.PodUID == uid
			if !gangBound && e.Subject != uid ||
				next.PodUID != uid || next.ResourceVersion != e.Version ||
				next.Operation != e.Operation || next.Ready || next.ReadyVersion != 0 ||
				e.Kind != "Bound" && e.Kind != "NominationBound" && e.Kind != "GangBound" {
				return model.Invalid("binding creation does not match operation")
			}
			if gangBound && w.Queue[uid].Gang == "" {
				return model.Invalid("gang binding lacks a group member")
			}
		default:
			if e.Subject != uid || e.Kind != "ReadinessObserved" || next.ReadyVersion != e.Version ||
				next.Ready == old.Ready {
				return model.Invalid("binding update is not a readiness transition")
			}
			identity := *next
			identity.Ready, identity.ReadyVersion = old.Ready, old.ReadyVersion
			if identity != old {
				return model.Invalid("readiness update changed binding identity")
			}
		}
	}
	return nil
}

func disruptionDelta(w model.World, d Delta, e model.Event) error {
	if err := evictionDelta(w, d, e); err != nil {
		return err
	}
	for uid, next := range d.Nominations {
		if next == nil || next.PodUID != uid || next.ResourceVersion != e.Version {
			return model.Invalid("nomination version")
		}
		old, exists := w.Nominations[uid]
		if e.Kind == "NominationAccepted" {
			if exists && old.State == model.NominationActive ||
				next.ID != e.Operation || next.State != model.NominationActive {
				return model.Invalid("new nomination superseded active reservation")
			}
			continue
		}
		if !exists || old.State != model.NominationActive || next.ID != old.ID ||
			old.NodeUID != next.NodeUID || old.Attempt != next.Attempt {
			return model.Invalid("nomination mutation replaced its owner")
		}
		switch e.Kind {
		case "TerminationObserved":
			if next.State != model.NominationActive || !next.Held.Fits(old.Held) {
				return model.Invalid("invalid reservation growth")
			}
		case "NominationBound":
			if next.State != model.NominationBound {
				return model.Invalid("reservation not consumed")
			}
		case "NominationCancelled", "DrainStarted":
			if next.State != model.NominationCancelled {
				return model.Invalid("reservation not cancelled")
			}
		default:
			return model.Invalid("unknown nomination change")
		}
	}
	for uid, next := range d.Drains {
		if next == nil || next.NodeUID != uid || next.ResourceVersion != e.Version || e.Subject != uid {
			return model.Invalid("drain mutation identity")
		}
		old, exists := w.Drains[uid]
		if !exists {
			if e.Kind != "DrainStarted" || next.Operation != e.Operation || next.CordonVersion != e.Version {
				return model.Invalid("drain started without fence")
			}
			continue
		}
		if e.Kind != "DrainAdvanced" || old.CordonVersion != next.CordonVersion || old.Operation != next.Operation ||
			old.Phase == model.DrainCompleted {
			return model.Invalid("invalid drain advancement")
		}
	}
	return nil
}

func evictionDelta(w model.World, d Delta, e model.Event) error {
	for id, next := range d.Evictions {
		if next == nil || next.ID != id {
			return model.Invalid("eviction receipt deletion or identity")
		}
		old, exists := w.Evictions[id]
		if !exists {
			if next.AcceptedVersion != e.Version || next.Operation != e.Operation || next.State != model.EvictionAccepted ||
				next.DispatchedVersion != 0 || next.FinishedVersion != 0 || e.Kind != "NominationAccepted" && e.Kind != "DrainAdvanced" {
				return model.Invalid("receipt created outside admission")
			}
			continue
		}
		if old.State != model.EvictionAccepted || old.BindingVersion != next.BindingVersion || old.PodUID != next.PodUID ||
			old.NodeUID != next.NodeUID || old.AcceptedVersion != next.AcceptedVersion {
			return model.Invalid("receipt identity or terminal state changed")
		}
		switch e.Kind {
		case "EvictionDispatched":
			if e.Subject != old.NodeUID || old.DispatchedVersion != 0 || next.State != model.EvictionAccepted || next.DispatchedVersion != e.Version {
				return model.Invalid("eviction dispatch state")
			}
		case "TerminationObserved":
			if e.Subject != old.PodUID || next.State != model.EvictionTerminated || next.FinishedVersion != e.Version ||
				old.DispatchedVersion == 0 || next.DispatchedVersion != old.DispatchedVersion {
				return model.Invalid("eviction termination state")
			}
		case "NominationCancelled", "DrainStarted":
			if old.DispatchedVersion != 0 || next.DispatchedVersion != 0 || next.State != model.EvictionCancelled || next.FinishedVersion != e.Version {
				return model.Invalid("dispatched work cannot be cancelled by reservation")
			}
		default:
			return model.Invalid(fmt.Sprintf("receipt mutation inside %s", e.Kind))
		}
	}
	return nil
}
