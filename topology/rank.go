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
	APIVersion string      `json:"apiVersion"`
	Version    uint64      `json:"resourceVersion"`
	PodUID     string      `json:"podUid"`
	PodVersion uint64      `json:"podVersion"`
	Domains    []Domain    `json:"domains"`
	Candidates []Candidate `json:"candidates"`
	Selected   *Candidate  `json:"selected,omitempty"`
}

func (v Snapshot) assess(uid string, domains map[string]Domain, used model.Vector, owner string) Candidate {
	return assess(v.World.Nodes, v.Pod, v.Holds, uid, domains, used, owner, v.matches(v.Pod))
}

// assess is the single candidate rule shared by the baseline snapshot, the
// hypothetical preemption view and the incremental cache. Callers pass the
// domain population, node usage, active holds and spread verdict observed at
// one watermark.
func assess(nodes map[string]model.NodeRecord, pod model.PodSpec, holds map[string]model.Nomination,
	uid string, domains map[string]Domain, used model.Vector, owner string, spreads bool) Candidate {
	node := nodes[uid]
	c := Candidate{NodeUID: uid, NodeVersion: node.ResourceVersion, Zone: node.Zone}
	switch {
	case !node.Ready || node.Retired:
		c.Reason = NodeUnavailable
	case node.CordonVersion != 0:
		c.Reason = NodeCordoned
	case !pod.NodeSelector.Matches(node.Labels):
		c.Reason = SelectorMismatch
	default:
		if !node.Eligible(pod) {
			c.Reason = UntoleratedTaint
		}
	}
	if c.Reason != "" {
		return c
	}
	c.Eligible = true
	free := node.Allocatable.Sub(used)
	if hold, found := holds[uid]; found && hold.PodUID != owner {
		free = free.Sub(hold.Held)
	}
	c.Remaining = free.Sub(pod.Requests)
	if !free.Fits(pod.Requests) {
		c.Reason = InsufficientCapacity
		return c
	}
	if pod.Spread != nil {
		count := domains[node.Zone].Resident
		floor := count
		for _, domain := range domains {
			floor = min(floor, domain.Resident)
		}
		if spreads {
			count++
		}
		c.Skew = count - floor
		if c.Skew > pod.Spread.MaxSkew {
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
	return planWith(w, pod, view.Domains, view.Usage, view.Holds)
}

func planWith(w model.World, pod model.PodSpec, domains map[string]Domain, usage map[string]model.Vector,
	holds map[string]model.Nomination) Plan {
	spreads := pod.Spread != nil && pod.Spread.Selector.Matches(pod.Labels)
	plan := Plan{
		APIVersion: model.Version, Version: w.Version, PodUID: pod.UID, PodVersion: pod.ResourceVersion,
		Domains: SortedDomains(domains), Candidates: make([]Candidate, 0, len(w.Nodes)),
	}
	for uid := range w.Nodes {
		plan.Candidates = append(plan.Candidates, assess(w.Nodes, pod, holds, uid, domains, usage[uid], pod.UID, spreads))
	}
	slices.SortFunc(plan.Candidates, compare)
	if len(plan.Candidates) > 0 && plan.Candidates[0].Feasible {
		selected := plan.Candidates[0]
		plan.Selected = &selected
	}
	return plan
}
