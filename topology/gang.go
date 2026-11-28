package topology

import (
	"podweave/model"
)

type GangMemberPlan struct {
	PodUID     string     `json:"podUid"`
	PodVersion uint64     `json:"podVersion"`
	Selected   *Candidate `json:"selected,omitempty"`
	Reasons    []string   `json:"reasons,omitempty"`
}

// GangPlan is a joint assignment for one group. Feasible is true only when every
// member has a distinct step that fits capacity and its own topology rules.
type GangPlan struct {
	APIVersion string           `json:"apiVersion"`
	Version    uint64           `json:"resourceVersion"`
	Key        string           `json:"gangKey"`
	Namespace  string           `json:"namespace"`
	Name       string           `json:"name"`
	Size       int              `json:"size"`
	Members    []GangMemberPlan `json:"members"`
	Feasible   bool             `json:"feasible"`
	Reason     string           `json:"reason"`
}

const (
	GangFits       = "GangFits"
	GangIncomplete = "GangIncomplete"
)

// RankGang places every member of a group, folding earlier members back into the
// snapshot so later members see their capacity and spread contribution. It stops
// at the first member that cannot be placed; the group is then wholly infeasible.
func RankGang(w model.World, group model.GangGroup) GangPlan {
	plan := GangPlan{
		APIVersion: model.Version, Version: w.Version, Key: group.Key, Namespace: group.Namespace,
		Name: group.Name, Size: group.Size, Members: make([]GangMemberPlan, 0, group.Size),
	}
	if len(group.Pods) != group.Size {
		plan.Reason = GangIncomplete
		return plan
	}
	work := w.Clone()
	for _, uid := range group.Pods {
		pod := work.Pods[uid]
		member := GangMemberPlan{PodUID: uid, PodVersion: pod.ResourceVersion}
		placement := Rank(work, pod)
		if placement.Selected == nil {
			plan.Reason = rejection(placement)
			plan.Members = append(plan.Members, member)
			return plan
		}
		chosen := *placement.Selected
		member.Selected = &chosen
		plan.Members = append(plan.Members, member)
		work.Bindings[uid] = model.Binding{
			PodUID: uid, NodeUID: chosen.NodeUID, PodVersion: pod.ResourceVersion,
			NodeVersion: chosen.NodeVersion, ResourceVersion: work.Version, Requests: pod.Requests,
		}
	}
	plan.Feasible = true
	plan.Reason = GangFits
	return plan
}

func rejection(plan Plan) string {
	if len(plan.Domains) == 0 {
		return "NoEligibleDomain"
	}
	for _, candidate := range plan.Candidates {
		if !candidate.Feasible && candidate.Reason != "" {
			return candidate.Reason
		}
	}
	return "NoGangFit"
}
