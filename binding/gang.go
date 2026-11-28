package binding

import (
	"context"
	"time"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
	"podweave/topology"
)

// Assignment is one member's resolved node inside a joint placement.
type Assignment struct {
	PodUID      string `json:"podUid"`
	PodVersion  uint64 `json:"podVersion"`
	NodeUID     string `json:"nodeUid"`
	NodeVersion uint64 `json:"nodeVersion"`
}

// TryBindGang publishes every member of a group in one transaction. Either the
// whole group becomes bound or none of it does; a single stale node or consumed
// slot rejects the entire attempt and leaves the group for a later retry.
func (b Binder) TryBindGang(ctx context.Context, op string, gang model.GangClaim, plan topology.GangPlan, now time.Time) (state.Result, error) {
	if !plan.Feasible || plan.Key != gang.Key || len(plan.Members) != len(gang.Pods) {
		return state.Result{}, model.Invalid("gang plan and claim mismatch")
	}
	assignments := make([]Assignment, 0, len(plan.Members))
	for i, member := range plan.Members {
		if member.Selected == nil || member.PodUID != gang.Pods[i].PodUID || member.PodVersion != gang.Pods[i].PodVersion {
			return state.Result{}, model.Invalid("gang plan member mismatch")
		}
		assignments = append(assignments, Assignment{
			PodUID: member.PodUID, PodVersion: member.PodVersion,
			NodeUID: member.Selected.NodeUID, NodeVersion: member.Selected.NodeVersion,
		})
	}
	cmd := state.Command{ID: op, Kind: "GangBound", Subject: gang.Key, Expected: &plan.Version, Value: struct {
		Gang        model.GangClaim
		Assignments []Assignment
	}{gang, assignments}}
	return b.Store.Commit(ctx, cmd, func(w *model.World, e *model.Event) error {
		if err := queue.CurrentGang(w, gang, now); err != nil {
			return err
		}
		group, found := model.LiveGang(*w, gang.Key)
		if !found || len(group.Pods) != len(gang.Pods) {
			return model.Conflict("gang membership changed")
		}
		// Recompute the joint solution at the commit version. Any cordon,
		// capacity-loss or membership change since planning invalidates it.
		current := topology.RankGang(*w, group)
		if !current.Feasible {
			return model.Conflict(current.Reason)
		}
		for i, member := range current.Members {
			selected := assignments[i]
			if member.Selected == nil || member.Selected.NodeUID != selected.NodeUID ||
				member.Selected.NodeVersion != selected.NodeVersion || member.PodUID != selected.PodUID {
				return model.Conflict("gang placement no longer holds")
			}
		}
		for _, assignment := range assignments {
			row := w.Queue[assignment.PodUID]
			if row.State != model.Claimed || row.Gang != gang.Key {
				return model.Conflict("gang member is no longer claimed")
			}
			pod := w.Pods[assignment.PodUID]
			if err := bind(w, e, row, pod, w.Nodes[assignment.NodeUID], "Gang"); err != nil {
				return err
			}
		}
		return nil
	})
}
