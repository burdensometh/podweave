package topology

import (
	"cmp"
	"slices"

	"podweave/model"
)

const (
	Fits                 = "Fits"
	NodeUnavailable      = "NodeUnavailable"
	NodeCordoned         = "NodeCordoned"
	SelectorMismatch     = "NodeSelector"
	UntoleratedTaint     = "UntoleratedTaint"
	AffinityMismatch     = "AffinityMismatch"
	AffinityWaiting      = "AffinityWaiting"
	InsufficientCapacity = "InsufficientCapacity"
	SpreadViolation      = "SpreadViolation"
)

type Candidate struct {
	NodeUID     string       `json:"nodeUid"`
	NodeVersion uint64       `json:"nodeVersion"`
	Zone        string       `json:"zone"`
	Eligible    bool         `json:"eligible"`
	Feasible    bool         `json:"feasible"`
	Skew        int          `json:"skew"`
	Remaining   model.Vector `json:"remaining"`
	Reason      string       `json:"reason"`
}

type Plan struct {
	APIVersion string        `json:"apiVersion"`
	Version    uint64        `json:"resourceVersion"`
	PodUID     string        `json:"podUid"`
	PodVersion uint64        `json:"podVersion"`
	Affinity   *AffinityView `json:"affinity,omitempty"`
	Domains    []Domain      `json:"domains"`
	Candidates []Candidate   `json:"candidates"`
	Selected   *Candidate    `json:"selected,omitempty"`
}

func (v Snapshot) assess(uid string, domains map[string]Domain, used model.Vector, owner string) Candidate {
	node := v.World.Nodes[uid]
	c := Candidate{NodeUID: uid, NodeVersion: node.ResourceVersion, Zone: node.Zone}
	switch {
	case !node.Ready || node.Retired:
		c.Reason = NodeUnavailable
	case node.CordonVersion != 0:
		c.Reason = NodeCordoned
	case !v.Pod.NodeSelector.Matches(node.Labels):
		c.Reason = SelectorMismatch
	case v.Pod.Affinity != nil && !v.Affinity.Allows(node.Zone):
		// Affinity is checked after the explicit node selector but before
		// capacity and spread, so the remaining rules still apply within the
		// permitted domains.
		c.Reason = v.Affinity.Reason()
	default:
		if !node.Eligible(v.Pod) {
			c.Reason = UntoleratedTaint
		}
	}
	if c.Reason != "" {
		return c
	}
	c.Eligible = true
	free := node.Allocatable.Sub(used)
	if hold, found := v.Holds[uid]; found && hold.PodUID != owner {
		free = free.Sub(hold.Held)
	}
	c.Remaining = free.Sub(v.Pod.Requests)
	if !free.Fits(v.Pod.Requests) {
		c.Reason = InsufficientCapacity
		return c
	}
	if v.Pod.Spread != nil {
		count := domains[node.Zone].Resident
		floor := count
		for _, domain := range domains {
			floor = min(floor, domain.Resident)
		}
		if v.matches(v.Pod) {
			count++
		}
		c.Skew = count - floor
		if c.Skew > v.Pod.Spread.MaxSkew {
			c.Reason = SpreadViolation
			return c
		}
	}
	c.Feasible = true
	c.Reason = Fits
	return c
}

func compare(a, b Candidate) int {
	if a.Feasible != b.Feasible {
		if a.Feasible {
			return -1
		}
		return 1
	}
	if a.Feasible {
		if skew := cmp.Compare(a.Skew, b.Skew); skew != 0 {
			return skew
		}
		if remaining := model.CompareVector(a.Remaining, b.Remaining); remaining != 0 {
			return remaining
		}
	}
	return cmp.Compare(a.NodeUID, b.NodeUID)
}

func Rank(w model.World, pod model.PodSpec) Plan {
	view := Domains(w, pod)
	plan := Plan{
		APIVersion: model.Version, Version: w.Version, PodUID: pod.UID, PodVersion: pod.ResourceVersion,
		Domains: SortedDomains(view.Domains), Candidates: make([]Candidate, 0, len(w.Nodes)),
	}
	if pod.Affinity != nil {
		affinity := view.Affinity
		plan.Affinity = &affinity
	}
	for uid := range w.Nodes {
		plan.Candidates = append(plan.Candidates, view.Assess(uid, pod.UID))
	}
	slices.SortFunc(plan.Candidates, compare)
	if len(plan.Candidates) > 0 && plan.Candidates[0].Feasible {
		selected := plan.Candidates[0]
		plan.Selected = &selected
	}
	return plan
}
