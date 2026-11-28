package topology

import (
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"podweave/model"
	"podweave/state"
)

// memorySource drives a Cache from a full world plus a growing list of deltas,
// mirroring the state.Store contract without any file I/O.
type memorySource struct {
	world  model.World
	deltas []state.VersionDelta
}

func (m *memorySource) Snapshot() (model.World, error) { return m.world.Clone(), nil }

func (m *memorySource) Deltas(after uint64) ([]state.VersionDelta, uint64, error) {
	latest := m.world.Version
	if after == 0 || after > latest || len(m.deltas) == 0 || m.deltas[0].Version > after+1 {
		return nil, latest, nil
	}
	return append([]state.VersionDelta(nil), m.deltas[after+1-m.deltas[0].Version:]...), latest, nil
}

func (m *memorySource) commit(apply func(*model.World)) {
	next := m.world.Clone()
	next.Version++
	apply(&next)
	m.deltas = append(m.deltas, state.VersionDelta{Version: next.Version, Delta: testDelta(m.world, next)})
	m.world = next
}

// testDelta mirrors the unexported state.diff for the fields a placement view
// observes.
func testDelta(old, next model.World) state.Delta {
	d := state.Delta{}
	diffNodes := map[string]*model.NodeRecord{}
	for k, v := range next.Nodes {
		if o, found := old.Nodes[k]; !found || !reflect.DeepEqual(o, v) {
			value := v
			diffNodes[k] = &value
		}
	}
	for k := range old.Nodes {
		if _, found := next.Nodes[k]; !found {
			diffNodes[k] = nil
		}
	}
	diffPods := map[string]*model.PodSpec{}
	for k, v := range next.Pods {
		if o, found := old.Pods[k]; !found || !reflect.DeepEqual(o, v) {
			value := v
			diffPods[k] = &value
		}
	}
	for k := range old.Pods {
		if _, found := next.Pods[k]; !found {
			diffPods[k] = nil
		}
	}
	diffBindings := map[string]*model.Binding{}
	for k, v := range next.Bindings {
		if o, found := old.Bindings[k]; !found || !reflect.DeepEqual(o, v) {
			value := v
			diffBindings[k] = &value
		}
	}
	for k := range old.Bindings {
		if _, found := next.Bindings[k]; !found {
			diffBindings[k] = nil
		}
	}
	diffNominations := map[string]*model.Nomination{}
	for k, v := range next.Nominations {
		if o, found := old.Nominations[k]; !found || !reflect.DeepEqual(o, v) {
			value := v
			diffNominations[k] = &value
		}
	}
	for k := range old.Nominations {
		if _, found := next.Nominations[k]; !found {
			diffNominations[k] = nil
		}
	}
	if len(diffNodes) > 0 {
		d.Nodes = diffNodes
	}
	if len(diffPods) > 0 {
		d.Pods = diffPods
	}
	if len(diffBindings) > 0 {
		d.Bindings = diffBindings
	}
	if len(diffNominations) > 0 {
		d.Nominations = diffNominations
	}
	return d
}

func seedWorld() model.World {
	w := model.Empty()
	for i := 0; i < 6; i++ {
		uid := fmt.Sprintf("node-%d", i)
		w.Nodes[uid] = model.NodeRecord{
			UID: uid, Name: uid, Zone: fmt.Sprintf("zone-%d", i%3), Ready: true,
			ResourceVersion: 1, Allocatable: model.Vector{CPU: 16, Memory: 64, Slots: 8},
		}
	}
	w.Version = 1
	return w
}

func comparePlans(t *testing.T, label string, got, want Plan) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: cache plan differs from full recompute\n got=%+v\nwant=%+v", label, got, want)
	}
}

func TestCacheMatchesFullRecomputeAcrossRelabelAndTermination(t *testing.T) {
	source := &memorySource{world: seedWorld()}
	cache := NewCache()
	group := model.Selector{"app": "web"}
	spread := &model.SpreadRule{Selector: group, MaxSkew: 2}
	incoming := model.PodSpec{UID: "incoming", Namespace: "ns", Labels: group, Spread: spread,
		Requests: model.Vector{CPU: 1, Memory: 1, Slots: 1}}

	if err := cache.Sync(source); err != nil {
		t.Fatal(err)
	}
	comparePlans(t, "seed", cache.Plan(source.world, incoming), Rank(source.world, incoming))

	rng := rand.New(rand.NewSource(7))
	live := []string{}
	for round := 0; round < 40; round++ {
		switch rng.Intn(5) {
		case 0, 1: // bind a fresh resident matching the group
			uid := fmt.Sprintf("pod-%02d", round)
			node := fmt.Sprintf("node-%d", rng.Intn(6))
			requested := model.Vector{CPU: 1, Memory: 1, Slots: 1}
			source.commit(func(w *model.World) {
				w.Pods[uid] = model.PodSpec{UID: uid, Name: uid, Namespace: "ns", ResourceVersion: w.Version, Labels: group, Requests: requested}
				w.Bindings[uid] = model.Binding{PodUID: uid, NodeUID: node, Requests: requested, ResourceVersion: w.Version}
			})
			live = append(live, uid)
		case 2: // relabel one node between zones
			node := fmt.Sprintf("node-%d", rng.Intn(6))
			source.commit(func(w *model.World) {
				n := w.Nodes[node]
				n.Zone = fmt.Sprintf("zone-%d", rng.Intn(3))
				n.ResourceVersion = w.Version
				w.Nodes[node] = n
			})
		case 3: // terminate a resident, releasing its binding and counting out
			if len(live) == 0 {
				continue
			}
			index := rng.Intn(len(live))
			uid := live[index]
			live = append(live[:index], live[index+1:]...)
			source.commit(func(w *model.World) {
				delete(w.Bindings, uid)
				pod := w.Pods[uid]
				pod.Terminated, pod.ResourceVersion = true, w.Version
				w.Pods[uid] = pod
			})
		case 4: // toggle node readiness/taint: changes membership without a move
			node := fmt.Sprintf("node-%d", rng.Intn(6))
			source.commit(func(w *model.World) {
				n := w.Nodes[node]
				n.Ready = !n.Ready
				if n.Ready {
					n.Taints = nil
				} else {
					n.Taints = []string{"isolated"}
				}
				n.ResourceVersion = w.Version
				w.Nodes[node] = n
			})
		}
		if err := cache.Sync(source); err != nil {
			t.Fatal(err)
		}
		if cache.Version() != source.world.Version {
			t.Fatalf("cache at %d, world at %d", cache.Version(), source.world.Version)
		}
		comparePlans(t, fmt.Sprintf("round %d", round), cache.Plan(source.world, incoming), Rank(source.world, incoming))
	}
}

func TestCacheIgnoresStaleDeltasAfterGap(t *testing.T) {
	source := &memorySource{world: seedWorld()}
	cache := NewCache()
	if err := cache.Sync(source); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		source.commit(func(w *model.World) {
			n := w.Nodes["node-0"]
			n.Zone = fmt.Sprintf("zone-%d", i%3)
			n.ResourceVersion = w.Version
			w.Nodes["node-0"] = n
		})
	}
	// A source that has compacted its history cannot serve the watermark; the
	// cache must rebuild from the snapshot, not replay a partial tail.
	source.deltas = source.deltas[len(source.deltas)-1:]
	if err := cache.Sync(source); err != nil {
		t.Fatal(err)
	}
	group := model.Selector{"app": "web"}
	pod := model.PodSpec{UID: "p", Namespace: "ns", Labels: group, Spread: &model.SpreadRule{Selector: group, MaxSkew: 2}}
	comparePlans(t, "after gap", cache.Plan(source.world, pod), Rank(source.world, pod))
	if cache.Version() != source.world.Version {
		t.Fatalf("cache at %d, world at %d", cache.Version(), source.world.Version)
	}
}

func TestRebuildDropsOldPopulations(t *testing.T) {
	source := &memorySource{world: seedWorld()}
	cache := NewCache()
	if err := cache.Sync(source); err != nil {
		t.Fatal(err)
	}
	group := model.Selector{"app": "web"}
	pod := model.PodSpec{UID: "p", Namespace: "ns", Labels: group, Spread: &model.SpreadRule{Selector: group, MaxSkew: 2}}
	_ = cache.Plan(source.world, pod) // materialize a profile

	// A different instance entirely: the old group counts must not survive.
	other := seedWorld()
	other.Version = 99
	for uid, n := range other.Nodes {
		n.Zone = "zone-x"
		other.Nodes[uid] = n
	}
	cache.Rebuild(other)
	plan := cache.Plan(other, pod)
	if len(plan.Domains) != 1 || plan.Domains[0].Zone != "zone-x" || plan.Domains[0].Members != 6 || plan.Domains[0].Resident != 0 {
		t.Fatalf("rebuilt domains carry old population: %+v", plan.Domains)
	}
}

func largeWorld() model.World {
	w := model.Empty()
	group := model.Selector{"app": "workers"}
	for i := 0; i < 5000; i++ {
		uid := fmt.Sprintf("node-%04d", i)
		w.Nodes[uid] = model.NodeRecord{
			UID: uid, Name: uid, Zone: fmt.Sprintf("zone-%d", i%5), Ready: true, ResourceVersion: 1,
			Allocatable: model.Vector{CPU: 8000, Memory: 1 << 30, Slots: 30},
		}
		for row := 0; row < 10; row++ {
			pod := fmt.Sprintf("pod-%04d-%02d", i, row)
			w.Pods[pod] = model.PodSpec{UID: pod, Name: pod, Namespace: "bench", ResourceVersion: 1,
				Labels: group, Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}}
			w.Bindings[pod] = model.Binding{PodUID: pod, NodeUID: uid, ResourceVersion: 1,
				Requests: model.Vector{CPU: 100, Memory: 64, Slots: 1}}
		}
	}
	w.Version = 1
	return w
}

func TestRelabelTouchesOnlyResidentsOfThatNode(t *testing.T) {
	world := largeWorld()
	source := &memorySource{world: world}
	cache := NewCache()
	if err := cache.Sync(source); err != nil {
		t.Fatal(err)
	}
	group := model.Selector{"app": "workers"}
	incoming := model.PodSpec{UID: "incoming", Namespace: "bench", Labels: group,
		Requests: model.Vector{CPU: 50, Memory: 64, Slots: 1},
		Spread:   &model.SpreadRule{Selector: group, MaxSkew: 2}}
	_ = cache.Plan(source.world, incoming) // materialize the group profile once

	// One node relabels its zone. Every other resident, all fifty thousand of
	// them, must be left alone; only this node's ten residents are visited.
	source.commit(func(w *model.World) {
		n := w.Nodes["node-0000"]
		n.Zone = "zone-1"
		n.ResourceVersion = w.Version
		w.Nodes["node-0000"] = n
	})
	before := cache.ResidentVisits()
	if err := cache.Sync(source); err != nil {
		t.Fatal(err)
	}
	if visited := cache.ResidentVisits() - before; visited > 1000 {
		t.Fatalf("relabel inspected %d resident entries; hot path must stay under 1000", visited)
	}
	comparePlans(t, "large relabel", cache.Plan(source.world, incoming), Rank(source.world, incoming))
}

func BenchmarkRelabelWarmCache(b *testing.B) {
	world := largeWorld()
	cache := NewCache()
	cache.Rebuild(world)
	group := model.Selector{"app": "workers"}
	incoming := model.PodSpec{UID: "incoming", Namespace: "bench", Labels: group,
		Requests: model.Vector{CPU: 50, Memory: 64, Slots: 1},
		Spread:   &model.SpreadRule{Selector: group, MaxSkew: 2}}
	_ = cache.Plan(world, incoming)

	// Precompute one relabel delta per iteration so the measurement covers the
	// hot path itself: apply the committed change, then plan.
	deltas := make([]state.VersionDelta, b.N)
	for i := range deltas {
		node := world.Nodes["node-0000"]
		zone := "zone-1"
		if i%2 == 1 {
			zone = "zone-0"
		}
		node.Zone, node.ResourceVersion = zone, uint64(i)+2
		value := node
		deltas[i] = state.VersionDelta{Version: uint64(i) + 2, Delta: state.Delta{
			Nodes: map[string]*model.NodeRecord{"node-0000": &value},
		}}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := cache.Apply(deltas[i]); err != nil {
			b.Fatal(err)
		}
		world.Version = deltas[i].Version
		world.Nodes["node-0000"] = *deltas[i].Delta.Nodes["node-0000"]
		plan := cache.Plan(world, incoming)
		if len(plan.Domains) != 5 || plan.Selected == nil {
			b.Fatal("invalid plan")
		}
	}
}

func BenchmarkFullRankBaseline(b *testing.B) {
	world := largeWorld()
	group := model.Selector{"app": "workers"}
	incoming := model.PodSpec{UID: "incoming", Namespace: "bench", Labels: group,
		Requests: model.Vector{CPU: 50, Memory: 64, Slots: 1},
		Spread:   &model.SpreadRule{Selector: group, MaxSkew: 2}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Rank(world, incoming)
	}
}
