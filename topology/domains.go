package topology

import (
	"cmp"
	"maps"
	"slices"

	"podweave/model"
)

type Domain struct {
	Zone     string `json:"zone"`
	Rack     string `json:"rack,omitempty"`
	Members  int    `json:"eligibleNodes"`
	Resident int    `json:"resident"`
}

type Snapshot struct {
	World     model.World
	Pod       model.PodSpec
	Domains   map[string]Domain
	Racks     map[string]Domain
	NodeZones map[string]string
	NodeRacks map[string]string
	Usage     map[string]model.Vector
	Holds     map[string]model.Nomination
}

// rackKey qualifies a rack by its zone so identical rack names in different
// zones stay separate domains.
func rackKey(zone, rack string) string { return zone + "/" + rack }

func Domains(w model.World, pod model.PodSpec) Snapshot {
	view := Snapshot{
		World: w, Pod: pod, Domains: map[string]Domain{}, NodeZones: map[string]string{},
		Usage: map[string]model.Vector{}, Holds: map[string]model.Nomination{},
	}
	ranked := pod.Spread != nil && pod.Spread.Rack != nil
	if ranked {
		view.Racks = map[string]Domain{}
		view.NodeRacks = map[string]string{}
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
		if ranked {
			key := rackKey(node.Zone, node.Rack)
			r := view.Racks[key]
			r.Zone = node.Zone
			r.Rack = node.Rack
			r.Members++
			view.Racks[key] = r
			view.NodeRacks[uid] = key
		}
	}
	for uid, b := range w.Bindings {
		view.Usage[b.NodeUID] = view.Usage[b.NodeUID].Add(b.Requests)
		zone, eligible := view.NodeZones[b.NodeUID]
		if eligible && view.matches(w.Pods[uid]) {
			d := view.Domains[zone]
			d.Resident++
			view.Domains[zone] = d
			if ranked {
				key := view.NodeRacks[b.NodeUID]
				r := view.Racks[key]
				r.Resident++
				view.Racks[key] = r
			}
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
	slices.SortFunc(rows, func(a, b Domain) int {
		if order := cmp.Compare(a.Zone, b.Zone); order != 0 {
			return order
		}
		return cmp.Compare(a.Rack, b.Rack)
	})
	return rows
}

type Hypothesis struct {
	domains map[string]Domain
	racks   map[string]Domain
	used    model.Vector
	removed map[string]bool
	view    Snapshot
	nodeUID string
}

func (v Snapshot) Hypothetical(node string) *Hypothesis {
	return &Hypothesis{domains: maps.Clone(v.Domains), racks: maps.Clone(v.Racks), used: v.Usage[node], removed: map[string]bool{}, view: v, nodeUID: node}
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
		if h.racks != nil {
			key := h.view.NodeRacks[b.NodeUID]
			r := h.racks[key]
			r.Resident--
			h.racks[key] = r
		}
	}
	return nil
}

func (h *Hypothesis) Assess(owner string) Candidate {
	return h.view.assess(h.nodeUID, h.domains, h.racks, h.used, owner)
}

func (h *Hypothesis) Evidence() []Domain { return SortedDomains(h.domains) }

func (h *Hypothesis) RackEvidence() []Domain {
	if h.racks == nil {
		return nil
	}
	return SortedDomains(h.racks)
}

func (v Snapshot) Assess(node, owner string) Candidate {
	return v.assess(node, v.Domains, v.Racks, v.Usage[node], owner)
}
