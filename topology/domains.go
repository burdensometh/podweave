package topology

import (
	"cmp"
	"maps"
	"slices"

	"podweave/model"
)

type Domain struct {
	Zone     string `json:"zone"`
	Members  int    `json:"eligibleNodes"`
	Resident int    `json:"resident"`
}

type Snapshot struct {
	World     model.World
	Pod       model.PodSpec
	Domains   map[string]Domain
	NodeZones map[string]string
	Usage     map[string]model.Vector
	Holds     map[string]model.Nomination
}

func Domains(w model.World, pod model.PodSpec) Snapshot {
	view := Snapshot{
		World: w, Pod: pod, Domains: map[string]Domain{}, NodeZones: map[string]string{},
		Usage: map[string]model.Vector{}, Holds: map[string]model.Nomination{},
	}
	for uid, node := range w.Nodes {
		if !node.Eligible(pod) {
			continue
		}
		d := view.Domains[node.Zone]
		d.Zone = node.Zone
		d.Members++
		view.Domains[node.Zone] = d
		view.NodeZones[uid] = node.Zone
	}
	for uid, b := range w.Bindings {
		view.Usage[b.NodeUID] = view.Usage[b.NodeUID].Add(b.Requests)
		zone, eligible := view.NodeZones[b.NodeUID]
		if eligible && view.matches(w.Pods[uid]) {
			d := view.Domains[zone]
			d.Resident++
			view.Domains[zone] = d
		}
	}
	for _, n := range w.Nominations {
		if n.State == model.NominationActive {
			view.Holds[n.NodeUID] = n
		}
	}
	return view
}

func (v Snapshot) matches(pod model.PodSpec) bool {
	return v.Pod.Spread != nil && pod.Namespace == v.Pod.Namespace && v.Pod.Spread.Selector.Matches(pod.Labels)
}

func SortedDomains(domains map[string]Domain) []Domain {
	rows := make([]Domain, 0, len(domains))
	for _, domain := range domains {
		rows = append(rows, domain)
	}
	slices.SortFunc(rows, func(a, b Domain) int { return cmp.Compare(a.Zone, b.Zone) })
	return rows
}

type Hypothesis struct {
	domains map[string]Domain
	used    model.Vector
	removed map[string]bool
	view    Snapshot
	nodeUID string
}

func (v Snapshot) Hypothetical(node string) *Hypothesis {
	return &Hypothesis{domains: maps.Clone(v.Domains), used: v.Usage[node], removed: map[string]bool{}, view: v, nodeUID: node}
}

// Remove projects a genuine Binding out of the same inventory snapshot.
func (h *Hypothesis) Remove(uid string) error {
	b, found := h.view.World.Bindings[uid]
	if !found || b.NodeUID != h.nodeUID || h.removed[uid] {
		return model.Invalid("invalid hypothetical victim")
	}
	h.removed[uid] = true
	h.used = h.used.Sub(b.Requests)
	if zone, eligible := h.view.NodeZones[b.NodeUID]; eligible && h.view.matches(h.view.World.Pods[uid]) {
		d := h.domains[zone]
		d.Resident--
		h.domains[zone] = d
	}
	return nil
}

func (h *Hypothesis) Assess(owner string) Candidate {
	return h.view.assess(h.nodeUID, h.domains, h.used, owner)
}

// CapacityFits reports whether the node's remaining free vector satisfies the
// pod's requests under the current hypothesis. It is the capacity half of
// Assess without the domain or spread evaluation, so when the node itself is
// eligible for the pod (as every node in Snapshot.NodeZones is) a false
// result means Assess could only report InsufficientCapacity.
func (h *Hypothesis) CapacityFits(owner string) bool {
	node := h.view.World.Nodes[h.nodeUID]
	free := node.Allocatable.Sub(h.used)
	if hold, found := h.view.Holds[h.nodeUID]; found && hold.PodUID != owner {
		free = free.Sub(hold.Held)
	}
	return free.Fits(h.view.Pod.Requests)
}

func (h *Hypothesis) Evidence() []Domain { return SortedDomains(h.domains) }

func (v Snapshot) Assess(node, owner string) Candidate {
	return v.assess(node, v.Domains, v.Usage[node], owner)
}
