package topology

import (
	"strconv"
	"testing"

	"podweave/model"
)

func anchorSelector(app string) *model.AffinityRule {
	return &model.AffinityRule{Selector: model.Selector{"app": app}}
}

func available() model.Vector {
	return model.Vector{CPU: 1000, Memory: 1 << 20, Slots: 4}
}

// threeZones builds one Ready node per zone a, b, c, named na/nb/nc.
func threeZones() model.World {
	w := model.Empty()
	for _, id := range []string{"na", "nb", "nc"} {
		w.Nodes[id] = model.NodeRecord{UID: id, Name: id, Zone: "zone-" + id[1:], Ready: true, Allocatable: available()}
	}
	return w
}

func bindMember(w *model.World, uid, node string, labels model.Selector, ready bool) {
	(*w).Pods[uid] = model.PodSpec{UID: uid, Name: uid, Namespace: "demo", Labels: labels}
	(*w).Bindings[uid] = model.Binding{PodUID: uid, NodeUID: node, Requests: model.Vector{CPU: 1, Slots: 1}, Ready: ready}
}

func TestAffinityReadyAnchorRestrictsToAnchorZone(t *testing.T) {
	w := threeZones()
	bindMember(&w, "anchor", "na", model.Selector{"app": "web"}, true)
	pod := model.PodSpec{UID: "next", Name: "next", Namespace: "demo", Labels: model.Selector{"app": "web"},
		Requests: model.Vector{CPU: 1, Slots: 1}, Affinity: anchorSelector("web")}
	plan := Rank(w, pod)
	if plan.Selected == nil || plan.Selected.Zone != "zone-a" {
		t.Fatalf("expected zone-a placement, got %+v", plan.Selected)
	}
	if plan.Affinity == nil || plan.Affinity.Waiting || len(plan.Affinity.Zones) != 1 || plan.Affinity.Zones[0] != "zone-a" {
		t.Fatalf("affinity view %+v", plan.Affinity)
	}
	for _, c := range plan.Candidates {
		if c.Zone != "zone-a" && c.Reason != AffinityMismatch {
			t.Fatalf("non-anchor zone %s should be AffinityMismatch, got %q", c.Zone, c.Reason)
		}
	}
}

func TestAffinitySameNamespaceOnly(t *testing.T) {
	w := threeZones()
	// A Ready member in another namespace must not pin this pod.
	w.Pods["foreign"] = model.PodSpec{UID: "foreign", Namespace: "other", Labels: model.Selector{"app": "web"}}
	w.Bindings["foreign"] = model.Binding{PodUID: "foreign", NodeUID: "nb", Requests: model.Vector{Slots: 1}, Ready: true}
	pod := model.PodSpec{UID: "p", Name: "p", Namespace: "demo", Labels: model.Selector{"app": "web"},
		Requests: model.Vector{CPU: 1, Slots: 1}, Affinity: anchorSelector("web")}
	plan := Rank(w, pod)
	if plan.Affinity == nil || plan.Affinity.Waiting || len(plan.Affinity.Zones) != 0 {
		t.Fatalf("foreign anchor should not apply: %+v", plan.Affinity)
	}
	if plan.Selected == nil {
		t.Fatalf("self-matching pod with no local anchor should bootstrap")
	}
}

func TestAffinitySelfMatchingBootstrapsButBoundMemberBlocksOtherZones(t *testing.T) {
	w := threeZones()
	pod := model.PodSpec{UID: "p", Name: "p", Namespace: "demo", Labels: model.Selector{"app": "web"},
		Requests: model.Vector{CPU: 1, Slots: 1}, Affinity: anchorSelector("web")}
	first := Rank(w, pod)
	if first.Selected == nil || first.Affinity == nil || len(first.Affinity.Zones) != 0 || first.Affinity.Waiting {
		t.Fatalf("first self-matching pod should be free to bootstrap: %+v", first.Affinity)
	}
	// Model the first pod bound to zone-a but not yet Ready.
	bindMember(&w, "p", "na", model.Selector{"app": "web"}, false)
	second := pod
	second.UID, second.Name = "q", "q"
	plan := Rank(w, second)
	if plan.Affinity == nil || !plan.Affinity.Provisional || len(plan.Affinity.Zones) != 1 || plan.Affinity.Zones[0] != "zone-a" {
		t.Fatalf("bound-but-unready first member should hold bootstrap to its zone: %+v", plan.Affinity)
	}
	if plan.Selected == nil || plan.Selected.Zone != "zone-a" {
		t.Fatalf("second member should follow provisional anchor: %+v", plan.Selected)
	}
}

func TestAffinityNonSelfMatchingWaitsForAnchor(t *testing.T) {
	w := threeZones()
	pod := model.PodSpec{UID: "follower", Name: "follower", Namespace: "demo", Labels: model.Selector{"role": "reader"},
		Requests: model.Vector{CPU: 1, Slots: 1}, Affinity: anchorSelector("web")}
	plan := Rank(w, pod)
	if plan.Affinity == nil || !plan.Affinity.Waiting || plan.Selected != nil {
		t.Fatalf("non-self-matching pod without an anchor must wait: %+v %+v", plan.Affinity, plan.Selected)
	}
	for _, c := range plan.Candidates {
		if c.Feasible {
			t.Fatalf("waiting pod should have no feasible candidate: %+v", c)
		}
	}
	bindMember(&w, "anchor", "nb", model.Selector{"app": "web"}, true)
	plan = Rank(w, pod)
	if plan.Selected == nil || plan.Selected.Zone != "zone-b" {
		t.Fatalf("follower should join anchor zone-b: %+v", plan.Selected)
	}
}

func TestAffinityStillHonorsSelectorAndCapacity(t *testing.T) {
	w := threeZones()
	bindMember(&w, "anchor", "na", model.Selector{"app": "web"}, true)
	// The anchor zone node is full: the pinned pod cannot escape it.
	n := w.Nodes["na"]
	n.Allocatable = model.Vector{}
	w.Nodes["na"] = n
	pod := model.PodSpec{UID: "p", Name: "p", Namespace: "demo", Labels: model.Selector{"app": "web"},
		Requests: model.Vector{CPU: 1, Slots: 1}, Affinity: anchorSelector("web")}
	plan := Rank(w, pod)
	if plan.Selected != nil {
		t.Fatalf("pinned pod must not escape anchor zone for capacity: %+v", plan.Selected)
	}
	reasons := map[string]int{}
	for _, c := range plan.Candidates {
		reasons[c.Reason]++
	}
	if reasons[InsufficientCapacity] != 1 || reasons[AffinityMismatch] != 2 {
		t.Fatalf("unexpected rejection mix %+v", reasons)
	}
}

func TestAffinitySpreadStillAppliesWithinAnchorZone(t *testing.T) {
	w := model.Empty()
	for _, id := range []string{"a1", "a2", "b1"} {
		zone := "zone-a"
		if id == "b1" {
			zone = "zone-b"
		}
		w.Nodes[id] = model.NodeRecord{UID: id, Name: id, Zone: zone, Ready: true, Allocatable: available()}
	}
	group := model.Selector{"app": "web"}
	w.Pods["anchor"] = model.PodSpec{UID: "anchor", Namespace: "demo", Labels: group}
	w.Bindings["anchor"] = model.Binding{PodUID: "anchor", NodeUID: "a1", Requests: model.Vector{Slots: 1}, Ready: true}
	pod := model.PodSpec{UID: "p", Name: "p", Namespace: "demo", Labels: group, Requests: model.Vector{CPU: 1, Slots: 1},
		Affinity: anchorSelector("web"), Spread: &model.SpreadRule{Selector: group, MaxSkew: 1}}
	plan := Rank(w, pod)
	// zone-a would hold two spread residents against a floor of zero: spreading
	// still rejects the only affinity-permitted domain.
	if plan.Selected != nil {
		t.Fatalf("spread should still constrain the anchor zone: %+v", plan.Selected)
	}
	for _, c := range plan.Candidates {
		if c.Zone == "zone-a" && c.Reason != SpreadViolation {
			t.Fatalf("anchor zone reason %q, want SpreadViolation", c.Reason)
		}
	}
}

func TestAffinityRetiredMemberIsNotAnAnchor(t *testing.T) {
	w := threeZones()
	// A Ready binding on a retired node generation must not pin the pod.
	n := w.Nodes["nb"]
	n.Retired, n.Ready = true, false
	w.Nodes["nb"] = n
	w.Pods["stale"] = model.PodSpec{UID: "stale", Namespace: "demo", Labels: model.Selector{"app": "web"}}
	w.Bindings["stale"] = model.Binding{PodUID: "stale", NodeUID: "nb", Requests: model.Vector{Slots: 1}, Ready: true}
	pod := model.PodSpec{UID: "p", Name: "p", Namespace: "demo", Labels: model.Selector{"app": "web"},
		Requests: model.Vector{CPU: 1, Slots: 1}, Affinity: anchorSelector("web")}
	plan := Rank(w, pod)
	// The retired member leaves no anchor, so a self-matching pod may bootstrap.
	if plan.Affinity == nil || plan.Affinity.Waiting || len(plan.Affinity.Zones) != 0 {
		t.Fatalf("retired member should not anchor: %+v", plan.Affinity)
	}
	if plan.Selected == nil || plan.Selected.Zone == "zone-b" {
		t.Fatalf("self-matching pod should bootstrap an eligible non-retired zone: %+v", plan.Selected)
	}
}

func BenchmarkAffinityResolution(b *testing.B) {
	w := threeZones()
	for i := range 5000 {
		uid := "member-" + strconv.Itoa(i)
		w.Pods[uid] = model.PodSpec{UID: uid, Namespace: "bench", Labels: model.Selector{"app": "web"}}
		w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: "na", Requests: model.Vector{Slots: 1}, Ready: i%2 == 0}
	}
	pod := model.PodSpec{UID: "p", Name: "p", Namespace: "bench", Labels: model.Selector{"app": "web"},
		Requests: model.Vector{CPU: 1, Slots: 1}, Affinity: anchorSelector("web")}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if plan := Rank(w, pod); plan.Affinity == nil || len(plan.Affinity.Zones) != 1 {
			b.Fatal("affinity did not resolve")
		}
	}
}
