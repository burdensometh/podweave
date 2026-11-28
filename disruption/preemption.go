package disruption

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
	"podweave/topology"
)

type Planner struct {
	Store  *state.Store
	Policy queue.Policy
}

type Alternative struct {
	NodeUID     string              `json:"nodeUid"`
	NodeVersion uint64              `json:"nodeVersion"`
	Victims     []string            `json:"victims"`
	Budgets     []model.BudgetCheck `json:"budgets"`
	Domains     []topology.Domain   `json:"hypotheticalDomains"`
	BlockedBy   []string            `json:"blockedBy,omitempty"`
	Reason      string              `json:"reason"`
	MaxPriority int                 `json:"highestVictimPriority"`
}

type PreemptionPlan struct {
	APIVersion   string        `json:"apiVersion"`
	Version      uint64        `json:"resourceVersion"`
	PodUID       string        `json:"podUid"`
	PodVersion   uint64        `json:"podVersion"`
	Candidates   []Alternative `json:"candidates"`
	Selected     *Alternative  `json:"selected,omitempty"`
	// PrefixChecks counts full prefix assessments. Prefixes whose remaining
	// capacity obviously cannot fit are skipped without being assessed.
	PrefixChecks int           `json:"prefixChecks"`
	Reason       string        `json:"reason"`
}

func preemptionOrder(a, b Alternative) int {
	if order := cmp.Compare(a.MaxPriority, b.MaxPriority); order != 0 {
		return order
	}
	if order := cmp.Compare(len(a.Victims), len(b.Victims)); order != 0 {
		return order
	}
	return cmp.Compare(a.NodeUID, b.NodeUID)
}

func Plan(w model.World, pod model.PodSpec) PreemptionPlan {
	view := topology.Domains(w, pod)
	population := Count(w)
	residents := make(map[string][]string)
	pending := make(map[string]bool)
	for _, e := range w.Evictions {
		if e.State == model.EvictionAccepted {
			pending[e.PodUID] = true
		}
	}
	for uid, b := range w.Bindings {
		if !pending[uid] && w.Pods[uid].Priority < pod.Priority {
			residents[b.NodeUID] = append(residents[b.NodeUID], uid)
		}
	}
	plan := PreemptionPlan{APIVersion: model.Version, Version: w.Version, PodUID: pod.UID, PodVersion: pod.ResourceVersion, Candidates: []Alternative{}, Reason: "NoPreemptionFit"}
	nodeIDs := make([]string, 0, len(view.NodeZones))
	for uid := range view.NodeZones {
		nodeIDs = append(nodeIDs, uid)
	}
	slices.Sort(nodeIDs)
	for _, uid := range nodeIDs {
		alt := Alternative{NodeUID: uid, NodeVersion: w.Nodes[uid].ResourceVersion, Reason: "NoEligibleVictim"}
		if _, busy := view.Holds[uid]; busy {
			alt.Reason = "NodeAlreadyReserved"
			plan.Candidates = append(plan.Candidates, alt)
			continue
		}
		choices := residents[uid]
		slices.SortFunc(choices, func(a, b string) int {
			if order := cmp.Compare(w.Pods[a].Priority, w.Pods[b].Priority); order != 0 {
				return order
			}
			return cmp.Compare(a, b)
		})
		hyp := view.Hypothetical(uid)
		for _, victim := range choices {
			if err := hyp.Remove(victim); err != nil {
				break
			}
			alt.Victims = append(alt.Victims, victim)
			alt.MaxPriority = w.Pods[victim].Priority
			if !hyp.CapacityFits(pod.UID) {
				// Obviously infeasible: uid is eligible, so a full assessment
				// could only report InsufficientCapacity. Later victims free
				// even more, so keep extending the prefix without assessing it.
				alt.Reason = topology.InsufficientCapacity
				continue
			}
			plan.PrefixChecks++
			feasible := hyp.Assess(pod.UID)
			alt.Reason = feasible.Reason
			if !feasible.Feasible {
				continue
			}
			alt.Budgets, alt.BlockedBy = population.Evict(alt.Victims)
			alt.Domains = hyp.Evidence()
			if len(alt.BlockedBy) > 0 {
				alt.Reason = "BudgetBlocked"
				plan.Reason = alt.Reason
				// Every subsequent prefix contains this unaffordable prefix.
				break
			}
			alt.Reason = "PreemptionFits"
			if plan.Selected == nil || preemptionOrder(alt, *plan.Selected) < 0 {
				selected := alt
				plan.Selected = &selected
			}
			break
		}
		plan.Candidates = append(plan.Candidates, alt)
	}
	if plan.Selected != nil {
		plan.Reason = "PreemptionFits"
	}
	return plan
}

func (p Planner) Nominate(ctx context.Context, op string, claim model.Claim, planned PreemptionPlan, now time.Time) (state.Result, error) {
	if planned.Selected == nil || planned.PodUID != claim.PodUID || planned.PodVersion != claim.PodVersion {
		return state.Result{}, model.Invalid("preemption plan and claim mismatch")
	}
	cmd := state.Command{ID: op, Kind: "NominationAccepted", Subject: claim.PodUID, Expected: &planned.Version,
		Value: struct {
			Claim   model.Claim
			Node    string
			Victims []string
		}{claim, planned.Selected.NodeUID, planned.Selected.Victims}}
	return p.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		row, err := queue.Current(w, claim, now)
		if err != nil {
			return err
		}
		pod := w.Pods[row.PodUID]
		if topology.Rank(*w, pod).Selected != nil {
			return model.Conflict("direct placement became possible")
		}
		current := Plan(*w, pod)
		selected := current.Selected
		if selected == nil || selected.NodeUID != planned.Selected.NodeUID || selected.NodeVersion != planned.Selected.NodeVersion ||
			!slices.Equal(selected.Victims, planned.Selected.Victims) {
			return model.Conflict("preemption solution changed")
		}
		node := w.Nodes[selected.NodeUID]
		n := model.Nomination{
			ID: op, PodUID: pod.UID, PodVersion: pod.ResourceVersion, NodeUID: node.UID, NodeVersion: node.ResourceVersion,
			Attempt: claim.Attempt, ResourceVersion: w.Version, Requests: pod.Requests, Held: w.Free(node.UID, nil, pod.UID).Clamp().Min(pod.Requests),
			Victims: slices.Clone(selected.Victims), State: model.NominationActive,
		}
		for idx, victim := range n.Victims {
			id, err := receiptID(op, idx)
			if err != nil {
				return err
			}
			Evict(w, id, op, w.Bindings[victim], selected.Budgets, n.ID, "")
			n.Receipts = append(n.Receipts, id)
		}
		row.LeaveClaim(model.Nominated, "PreemptionReserved")
		w.Queue[claim.PodUID] = row
		w.Nominations[claim.PodUID] = n
		event.Reason = "PreemptionReserved"
		return nil
	})
}

func receiptID(op string, i int) (string, error) {
	digest, err := state.Digest(struct {
		Op       string
		Position int
	}{op, i})
	return "ev-" + digest, err
}

func Evict(w *model.World, id, operation string, b model.Binding, budgets []model.BudgetCheck, nomination, drain string) {
	w.Evictions[id] = model.EvictionReceipt{
		ID: id, Operation: operation, PodUID: b.PodUID, NodeUID: b.NodeUID, BindingVersion: b.ResourceVersion,
		NominationID: nomination, DrainNode: drain, AcceptedVersion: w.Version, State: model.EvictionAccepted,
		Budgets: slices.Clone(budgets),
	}
}

func (p Planner) Cancel(ctx context.Context, op, pod, id, reason string, now time.Time) (state.Result, error) {
	if !model.Token(reason) {
		return state.Result{}, model.Invalid("invalid cancellation reason")
	}
	cmd := state.Command{ID: op, Kind: "NominationCancelled", Subject: pod, Value: struct {
		ID     string
		Reason string
	}{id, reason}}
	return p.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		n, found := w.Nominations[pod]
		if !found {
			return model.ErrNotFound
		}
		if n.ID != id || n.State != model.NominationActive {
			return model.Conflict("active nomination changed")
		}
		CancelIn(w, n, reason, now, p.Policy)
		event.Reason = reason
		return nil
	})
}

func CancelIn(w *model.World, n model.Nomination, reason string, now time.Time, policy queue.Policy) {
	for _, id := range n.Receipts {
		r := w.Evictions[id]
		if r.State == model.EvictionAccepted && r.DispatchedVersion == 0 {
			r.State = model.EvictionCancelled
			r.FinishedVersion = w.Version
			w.Evictions[id] = r
		}
	}
	n.State, n.Reason, n.Held, n.ResourceVersion = model.NominationCancelled, reason, model.Vector{}, w.Version
	w.Nominations[n.PodUID] = n
	row := w.Queue[n.PodUID]
	queue.ParkEntry(&row, reason, now, policy)
	w.Queue[n.PodUID] = row
}

func (p Planner) Dispatch(ctx context.Context, op, node, id string) (state.Result, error) {
	cmd := state.Command{ID: op, Kind: "EvictionDispatched", Subject: node, Value: id}
	return p.Store.Commit(ctx, cmd, func(w *model.World, event *model.Event) error {
		r, found := w.Evictions[id]
		if !found {
			return model.ErrNotFound
		}
		if r.NodeUID != node || r.State != model.EvictionAccepted {
			return model.Conflict("eviction is not dispatchable for node")
		}
		if r.DispatchedVersion != 0 {
			return model.ErrNoChange
		}
		r.DispatchedVersion = w.Version
		w.Evictions[id] = r
		event.Reason = fmt.Sprintf("Dispatched:%s", r.ID)
		return nil
	})
}
