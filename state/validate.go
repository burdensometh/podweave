package state

import (
	"fmt"
	"slices"

	"podweave/model"
)

func Validate(w model.World) error {
	if w.APIVersion != model.Version || w.Nodes == nil || w.Pods == nil || w.PDBs == nil || w.Queue == nil || w.Bindings == nil ||
		w.Nominations == nil || w.Evictions == nil || w.Drains == nil || w.Operations == nil {
		return model.Invalid("v1 world tables")
	}
	if uint64(len(w.Operations)) != w.Version {
		return model.Invalid("operation count differs from world version")
	}
	versions := map[uint64]bool{}
	for id, entry := range w.Operations {
		ev := entry.Event
		if ev.Operation != id || !knownVersion(ev.Version, w) || versions[ev.Version] ||
			!model.Token(ev.Operation) || !model.Token(ev.Kind) || !model.Token(ev.Subject) || !hashPattern.MatchString(entry.Fingerprint) {
			return model.Invalid("operation ledger identity")
		}
		versions[ev.Version] = true
	}
	if err := validateInventory(w); err != nil {
		return err
	}
	if err := validateQueue(w); err != nil {
		return err
	}
	if err := validateSlotLending(w); err != nil {
		return err
	}
	if err := validateBindings(w); err != nil {
		return err
	}
	if err := validateDisruption(w); err != nil {
		return err
	}
	return nil
}

func knownVersion(version uint64, w model.World) bool { return version > 0 && version <= w.Version }

func validateInventory(w model.World) error {
	liveNames := map[string]bool{}
	for uid, n := range w.Nodes {
		if err := n.Validate(); err != nil {
			return err
		}
		if uid != n.UID || !knownVersion(n.ResourceVersion, w) {
			return model.Invalid("node table identity")
		}
		if !n.Retired {
			if liveNames[n.Name] {
				return model.Invalid("multiple current UIDs for node name")
			}
			liveNames[n.Name] = true
		}
	}
	for uid, p := range w.Pods {
		if err := p.Validate(); err != nil {
			return err
		}
		if uid != p.UID || !knownVersion(p.ResourceVersion, w) {
			return model.Invalid("pod table identity")
		}
	}
	for uid, p := range w.PDBs {
		if err := p.Validate(); err != nil {
			return err
		}
		if uid != p.UID || !knownVersion(p.ResourceVersion, w) {
			return model.Invalid("budget table identity")
		}
	}
	return nil
}

func validateQueue(w model.World) error {
	if len(w.Queue) != len(w.Pods) {
		return model.Invalid("queue and pod inventory differ")
	}
	for uid, q := range w.Queue {
		p, found := w.Pods[uid]
		if !found || q.PodUID != uid || q.PodVersion != p.ResourceVersion ||
			!knownVersion(q.SubmitSequence, w) || q.SubmitSequence > q.PodVersion || q.Failures < 0 {
			return model.Invalid("queue and pod version mismatch")
		}
		b, hasBinding := w.Bindings[uid]
		if hasBinding && b.PodVersion > q.PodVersion {
			return model.Invalid("binding uses future pod revision")
		}
		if hasBinding != (q.State == model.Bound) || p.Terminated != (q.State == model.Finished) {
			return model.Invalid("queue lifecycle differs from binding")
		}
		if q.State != model.Claimed && (q.ClaimOwner != "" || q.ClaimVersion != 0 || !q.ExpiresAt.IsZero() || q.SlotLender != "") {
			return model.Invalid("only active claims hold a lease")
		}
		if q.State != model.Parked && !q.NotBefore.IsZero() {
			return model.Invalid("only parked pods have a retry time")
		}
		switch q.State {
		case model.Admitted, model.Bound, model.Finished:
		case model.Claimed:
			if q.Attempt == 0 || !knownVersion(q.ClaimVersion, w) || !model.Token(q.ClaimOwner) || q.ExpiresAt.IsZero() {
				return model.Invalid("claim identity or expiration")
			}
		case model.Parked:
			if q.NotBefore.IsZero() || q.Failures == 0 || !model.Token(q.Reason) {
				return model.Invalid("parked pod requires retry state")
			}
		case model.Nominated:
			n, found := w.Nominations[uid]
			if !found || n.State != model.NominationActive || n.Attempt != q.Attempt || n.PodVersion != q.PodVersion {
				return model.Invalid("nominated entry lacks active plan")
			}
		default:
			return model.Invalid("unknown queue state")
		}
	}
	return nil
}

// validateSlotLending enforces the structural part of the slot-lending model
// without any queue policy: every SlotLender reference is a live, foreign
// claim (the claimant pod exists and belongs to another namespace). Single
// ownership and home-slot capacity are policy facts enforced atomically in
// planClaim when a claim is acquired; the lender namespace itself comes from
// policy and need not currently host any pod.
func validateSlotLending(w model.World) error {
	for uid, q := range w.Queue {
		if q.SlotLender == "" {
			continue
		}
		pod, found := w.Pods[uid]
		if !found || q.State != model.Claimed || !model.Label(q.SlotLender) ||
			q.SlotLender == pod.Namespace {
			return model.Invalid("slot lender must back a live foreign claim")
		}
	}
	return nil
}

func validateBindings(w model.World) error {
	usage := map[string]model.Vector{}
	for uid, b := range w.Bindings {
		n, nodeOK := w.Nodes[b.NodeUID]
		p, podOK := w.Pods[uid]
		op, opOK := w.Operations[b.Operation]
		if uid != b.PodUID || !podOK || !nodeOK || p.Terminated || p.Requests != b.Requests ||
			!knownVersion(b.ResourceVersion, w) || !opOK || op.Event.Version != b.ResourceVersion ||
			b.PodVersion == 0 || b.NodeVersion == 0 || b.PodVersion > p.ResourceVersion || b.NodeVersion > n.ResourceVersion ||
			b.ReadyVersion > w.Version || b.ReadyVersion != 0 && b.ReadyVersion < b.ResourceVersion || b.Ready && b.ReadyVersion == 0 {
			return model.Invalid("binding identity or status")
		}
		usage[b.NodeUID] = usage[b.NodeUID].Add(b.Requests)
		if !n.Allocatable.Fits(usage[b.NodeUID]) {
			return model.Invalid("node usage exceeds allocatable")
		}
	}
	for _, n := range w.Nominations {
		if n.State == model.NominationActive && !w.Nodes[n.NodeUID].Allocatable.Fits(usage[n.NodeUID].Add(n.Held)) {
			return model.Invalid("allocation plus reservation exceeds allocatable")
		}
	}
	return nil
}

func validateDisruption(w model.World) error {
	activeNode := map[string]bool{}
	for uid, n := range w.Nominations {
		if err := validateNomination(uid, n, w); err != nil {
			return err
		}
		if n.State == model.NominationActive {
			if activeNode[n.NodeUID] || w.Queue[uid].State != model.Nominated {
				return model.Invalid("conflicting active nomination")
			}
			activeNode[n.NodeUID] = true
		}
	}
	activeVictim := map[string]bool{}
	for id, e := range w.Evictions {
		if err := validateEviction(id, e, w); err != nil {
			return err
		}
		if e.State == model.EvictionAccepted {
			b, found := w.Bindings[e.PodUID]
			if !found || b.NodeUID != e.NodeUID || b.ResourceVersion != e.BindingVersion || activeVictim[e.PodUID] {
				return model.Invalid("pending eviction and live binding disagree")
			}
			activeVictim[e.PodUID] = true
		}
	}
	for uid, d := range w.Drains {
		if err := validateDrain(uid, d, w); err != nil {
			return err
		}
	}
	return nil
}

func validateNomination(uid string, n model.Nomination, w model.World) error {
	node, nodeOK := w.Nodes[n.NodeUID]
	p, podOK := w.Pods[uid]
	if uid != n.PodUID || !podOK || !nodeOK || !model.Token(n.ID) || !knownVersion(n.ResourceVersion, w) ||
		n.NodeVersion == 0 || n.NodeVersion > node.ResourceVersion || n.PodVersion == 0 || n.PodVersion > p.ResourceVersion ||
		n.Attempt == 0 || len(n.Victims) == 0 || len(n.Receipts) != len(n.Victims) ||
		n.Requests.Validate() != nil || n.Held.Validate() != nil || !n.Requests.Fits(n.Held) {
		return model.Invalid("nomination identity or reservation")
	}
	switch n.State {
	case model.NominationActive:
		if n.Requests != p.Requests || p.Terminated || node.Retired || node.CordonVersion != 0 {
			return model.Invalid("active nomination no longer owns pod or node")
		}
	case model.NominationBound, model.NominationCancelled:
		if n.Held != (model.Vector{}) {
			return model.Invalid("terminal nomination retains capacity")
		}
	default:
		return model.Invalid("unknown nomination state")
	}
	for i, victim := range n.Victims {
		r, exists := w.Evictions[n.Receipts[i]]
		if !exists || r.NominationID != n.ID || r.PodUID != victim || r.NodeUID != n.NodeUID ||
			victim == uid || slices.Contains(n.Victims[:i], victim) {
			return model.Invalid("nomination victim receipt mismatch")
		}
	}
	return nil
}

func validateEviction(id string, e model.EvictionReceipt, w model.World) error {
	entry, found := w.Operations[e.Operation]
	provenance := (e.NominationID != "") != (e.DrainNode != "")
	if id != e.ID || !model.Token(id) || !found || e.AcceptedVersion != entry.Event.Version ||
		!knownVersion(e.BindingVersion, w) || e.BindingVersion >= e.AcceptedVersion || !provenance ||
		e.DispatchedVersion > w.Version || e.DispatchedVersion != 0 && e.DispatchedVersion < e.AcceptedVersion ||
		e.FinishedVersion > w.Version || e.FinishedVersion != 0 && e.FinishedVersion < e.AcceptedVersion {
		return model.Invalid("eviction receipt version or provenance")
	}
	if _, found := w.Pods[e.PodUID]; !found {
		return model.Invalid("eviction has no victim pod")
	}
	if _, found := w.Nodes[e.NodeUID]; !found {
		return model.Invalid("eviction has no node")
	}
	if e.DrainNode != "" {
		d, found := w.Drains[e.DrainNode]
		if !found || d.NodeUID != e.NodeUID || !slices.Contains(d.Evictions, id) {
			return model.Invalid("eviction drain link")
		}
	}
	used := map[string]bool{}
	for _, budget := range e.Budgets {
		if used[budget.UID] || !model.Token(budget.UID) || budget.Version == 0 || budget.Version >= e.AcceptedVersion ||
			budget.Ready < 0 || budget.Held < 0 || budget.New < 0 || budget.MinAvailable < 0 || !budget.Allows() {
			return model.Invalid("eviction budget evidence")
		}
		used[budget.UID] = true
	}
	switch e.State {
	case model.EvictionAccepted:
		if e.FinishedVersion == 0 {
			return nil
		}
	case model.EvictionTerminated:
		if e.FinishedVersion >= e.DispatchedVersion && e.DispatchedVersion != 0 && w.Pods[e.PodUID].Terminated {
			return nil
		}
	case model.EvictionCancelled:
		if e.FinishedVersion != 0 && e.DispatchedVersion == 0 {
			return nil
		}
	}
	return model.Invalid(fmt.Sprintf("eviction state %q does not match receipt versions", e.State))
}

func validateDrain(uid string, d model.Drain, w model.World) error {
	node, exists := w.Nodes[uid]
	entry, found := w.Operations[d.Operation]
	if !exists || !found || d.NodeUID != uid || !knownVersion(d.ResourceVersion, w) ||
		d.CordonVersion == 0 || d.CordonVersion != node.CordonVersion || d.CordonVersion != entry.Event.Version ||
		d.ResourceVersion < d.CordonVersion {
		return model.Invalid("drain and node identity")
	}
	switch d.Phase {
	case model.DrainEvicting, model.DrainBlocked, model.DrainWaiting:
	case model.DrainCompleted:
		if w.Used(uid, nil) != (model.Vector{}) {
			return model.Invalid("completed drain still has live bindings")
		}
	default:
		return model.Invalid("unknown drain phase")
	}
	for i, id := range d.Evictions {
		if w.Evictions[id].DrainNode != uid || slices.Contains(d.Evictions[:i], id) {
			return model.Invalid("invalid drain receipt reference")
		}
	}
	return nil
}
