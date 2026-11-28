package topology

import (
	"cmp"
	"slices"

	"podweave/model"
)

// AffinityView records how a pod's optional same-zone affinity resolved against
// the current inventory. An enabled view with no zones and not waiting is the
// bootstrap case: a self-matching pod may choose any eligible domain.
type AffinityView struct {
	Enabled     bool     `json:"enabled"`
	Waiting     bool     `json:"waiting,omitempty"`
	Provisional bool     `json:"provisional,omitempty"`
	Zones       []string `json:"zones,omitempty"`
}

// Allows reports whether a node in the given zone may host the pod.
func (a AffinityView) Allows(zone string) bool {
	if !a.Enabled {
		return true
	}
	if a.Waiting {
		return false
	}
	if len(a.Zones) == 0 {
		return true
	}
	return slices.Contains(a.Zones, zone)
}

// Reason names why an otherwise eligible node was rejected by affinity.
func (a AffinityView) Reason() string {
	if a.Waiting {
		return AffinityWaiting
	}
	return AffinityMismatch
}

// anchorReady reports whether a bound pod is a settled same-domain anchor.
func anchorReady(w model.World, b model.Binding) bool {
	node := w.Nodes[b.NodeUID]
	return b.Ready && node.Ready && !node.Retired
}

// resolveAffinity finds the same-namespace anchors for pod. Ready members pin
// the pod to their zones. When none is Ready, only a self-matching pod may
// bootstrap: a bound but not-yet-Ready first member pins it to that member's
// zone, otherwise the pod may choose freely. Non-self-matching pods wait.
func resolveAffinity(w model.World, pod model.PodSpec, removed map[string]bool) AffinityView {
	if pod.Affinity == nil {
		return AffinityView{}
	}
	view := AffinityView{Enabled: true}
	anchored := map[string]bool{}
	provisional := map[string]bool{}
	for uid, b := range w.Bindings {
		if uid == pod.UID || removed[uid] {
			continue
		}
		member, found := w.Pods[uid]
		if !found || member.Namespace != pod.Namespace || !pod.Affinity.Selector.Matches(member.Labels) {
			continue
		}
		node := w.Nodes[b.NodeUID]
		if node.Retired {
			// A binding on a retired node can never become Ready and therefore
			// cannot host an anchor.
			continue
		}
		if anchorReady(w, b) {
			anchored[node.Zone] = true
		} else {
			provisional[node.Zone] = true
		}
	}
	self := pod.Affinity.Selector.Matches(pod.Labels)
	switch {
	case len(anchored) > 0:
		view.Zones = sortedZones(anchored)
	case !self:
		view.Waiting = true
	case len(provisional) > 0:
		// The first self-matching member already chose a domain; do not
		// bootstrap a second one elsewhere.
		view.Provisional = true
		view.Zones = sortedZones(provisional)
	}
	return view
}

func sortedZones(set map[string]bool) []string {
	zones := make([]string, 0, len(set))
	for zone := range set {
		zones = append(zones, zone)
	}
	slices.SortFunc(zones, cmp.Compare[string])
	return zones
}
