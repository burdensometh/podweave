package binding

import (
	"context"
	"time"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
	"podweave/topology"
)

type Binder struct {
	Store *state.Store
}

func (b Binder) TryBind(ctx context.Context, op string, claim model.Claim, plan topology.Plan, now time.Time) (state.Result, error) {
	if plan.Selected == nil || plan.PodUID != claim.PodUID || plan.PodVersion != claim.PodVersion {
		return state.Result{}, model.Invalid("placement plan and claim mismatch")
	}
	chosen := *plan.Selected
	cmd := state.Command{ID: op, Kind: "Bound", Subject: claim.PodUID, Expected: &plan.Version, Value: struct {
		Claim   model.Claim
		Node    string
		Version uint64
	}{claim, chosen.NodeUID, chosen.NodeVersion}}
	return b.Store.Commit(ctx, cmd, func(w *model.World, e *model.Event) error {
		row, err := queue.Current(w, claim, now)
		if err != nil {
			return err
		}
		pod := w.Pods[claim.PodUID]
		current := topology.Rank(*w, pod).Selected
		if current == nil || current.NodeUID != chosen.NodeUID || current.NodeVersion != chosen.NodeVersion {
			return model.Conflict("plan no longer selects the same feasible node")
		}
		return bind(w, e, row, pod, w.Nodes[chosen.NodeUID], "Direct")
	})
}

func CanCommit(w model.World, n model.Nomination) (bool, string) {
	view := topology.Domains(w, w.Pods[n.PodUID])
	return CanCommitView(w, n, func(uid string) topology.Candidate { return view.Assess(uid, n.PodUID) })
}

// CanCommitView evaluates the same admission rule as CanCommit but takes its
// candidate from a caller-supplied view. The controller passes the incremental
// cache so repeated checks for one group do not rescan every resident.
func CanCommitView(w model.World, n model.Nomination, assess func(uid string) topology.Candidate) (bool, string) {
	if n.State != model.NominationActive {
		return false, "Inactive"
	}
	pod, exists := w.Pods[n.PodUID]
	if !exists || pod.Terminated || pod.ResourceVersion != n.PodVersion {
		return false, "PodChanged"
	}
	node := w.Nodes[n.NodeUID]
	if !node.Eligible(pod) {
		return false, "NodeUnavailable"
	}
	for _, id := range n.Receipts {
		if w.Evictions[id].State != model.EvictionTerminated {
			return false, "VictimsPending"
		}
	}
	if !n.Held.Fits(n.Requests) {
		return false, "ReservationIncomplete"
	}
	if plan := assess(n.NodeUID); !plan.Feasible {
		return false, plan.Reason
	}
	return true, "ReadyToBind"
}

func (b Binder) CommitNominated(ctx context.Context, op, pod, nid string, expected uint64) (state.Result, error) {
	cmd := state.Command{ID: op, Kind: "NominationBound", Subject: pod, Expected: &expected, Value: nid}
	return b.Store.Commit(ctx, cmd, func(w *model.World, e *model.Event) error {
		n, exists := w.Nominations[pod]
		if !exists {
			return model.ErrNotFound
		}
		if n.ID != nid || n.State != model.NominationActive {
			return model.Conflict("nomination no longer owns pod")
		}
		ok, reason := CanCommit(*w, n)
		if !ok {
			return model.Conflict(reason)
		}
		row := w.Queue[pod]
		if row.State != model.Nominated || row.Attempt != n.Attempt {
			return model.Conflict("nomination attempt changed")
		}
		n.State, n.Held, n.ResourceVersion = model.NominationBound, model.Vector{}, w.Version
		w.Nominations[pod] = n
		return bind(w, e, row, w.Pods[pod], w.Nodes[n.NodeUID], "Reserved")
	})
}

func bind(w *model.World, e *model.Event, row model.QueueEntry, p model.PodSpec, n model.NodeRecord, reason string) error {
	if _, exists := w.Bindings[p.UID]; exists {
		return model.Conflict("pod already bound")
	}
	if !n.Eligible(p) || !w.Free(n.UID, nil, p.UID).Fits(p.Requests) {
		return model.Conflict("node capacity or lifecycle changed")
	}
	w.Bindings[p.UID] = model.Binding{
		PodUID: p.UID, NodeUID: n.UID, PodVersion: p.ResourceVersion, NodeVersion: n.ResourceVersion,
		ResourceVersion: w.Version, Operation: e.Operation, Requests: p.Requests,
	}
	row.LeaveClaim(model.Bound, reason)
	w.Queue[p.UID] = row
	e.Reason = reason
	return nil
}

type Capacity struct {
	NodeUID     string       `json:"nodeUid"`
	Allocatable model.Vector `json:"allocatable"`
	Used        model.Vector `json:"used"`
	Reserved    model.Vector `json:"reserved"`
	Free        model.Vector `json:"free"`
}

func CapacityView(w model.World, node string) (Capacity, error) {
	n, exists := w.Nodes[node]
	if !exists {
		return Capacity{}, model.ErrNotFound
	}
	result := Capacity{NodeUID: node, Allocatable: n.Allocatable, Used: w.Used(node, nil)}
	if plan, active := w.ActiveNomination(node); active {
		result.Reserved = plan.Held
	}
	result.Free = result.Allocatable.Sub(result.Used.Add(result.Reserved))
	return result, nil
}
