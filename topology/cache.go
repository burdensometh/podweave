package topology

import (
	"maps"
	"slices"
	"strings"
	"sync"

	"podweave/model"
	"podweave/state"
)

// maxGroups bounds the materialized placement profiles. A profile is cheap to
// rebuild on demand, so evicting the oldest keeps memory and per-delta work
// proportional to the groups actually being planned.
const maxGroups = 256

type podMeta struct {
	namespace string
	labels    model.Selector
}

// group is one placement profile: every pod with the same namespace, spread
// selector, node selector and tolerations sees the same eligible members and
// the same resident population.
type group struct {
	pod     model.PodSpec
	domains map[string]Domain
}

func (g *group) matches(meta podMeta) bool {
	return g.pod.Spread != nil && meta.namespace == g.pod.Namespace && g.pod.Spread.Selector.Matches(meta.labels)
}

func (g *group) addMember(zone string, delta int) {
	d := g.domains[zone]
	d.Zone, d.Members = zone, d.Members+delta
	if d.Members == 0 && d.Resident == 0 {
		delete(g.domains, zone)
		return
	}
	g.domains[zone] = d
}

func (g *group) addResident(zone string, delta int) {
	d := g.domains[zone]
	d.Zone, d.Resident = zone, d.Resident+delta
	if d.Members == 0 && d.Resident == 0 {
		delete(g.domains, zone)
		return
	}
	g.domains[zone] = d
}

// Cache maintains per-version domain populations for placement profiles. It is
// moved forward only by complete committed deltas, so a returned plan always
// describes one whole watermark. Any gap, including reopening a process or a
// relist past the retained delta window, discards every derived population and
// rebuilds from a snapshot instead of carrying old counts forward.
type Cache struct {
	mu       sync.Mutex
	seeded   bool
	version  uint64
	nodes    map[string]model.NodeRecord
	pods     map[string]podMeta
	bindings map[string]model.Binding
	usage    map[string]model.Vector
	byNode   map[string]map[string]struct{}
	holds    map[string]model.Nomination
	groups   map[string]*group
	order    []string

	// residentVisits records how many resident binding entries incremental
	// updates inspected. It documents and lets tests enforce the hot-path
	// bound; it is not part of any plan.
	residentVisits int
}

func NewCache() *Cache {
	return &Cache{
		nodes: map[string]model.NodeRecord{}, pods: map[string]podMeta{}, bindings: map[string]model.Binding{},
		usage: map[string]model.Vector{}, byNode: map[string]map[string]struct{}{},
		holds: map[string]model.Nomination{}, groups: map[string]*group{},
	}
}

// Version returns the watermark the cache currently reflects. Zero means the
// cache has never been seeded and callers must rebuild before trusting a plan.
func (c *Cache) Version() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.seeded {
		return 0
	}
	return c.version
}

// ResidentVisits returns the number of resident binding entries inspected by
// incremental updates since the last Rebuild.
func (c *Cache) ResidentVisits() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.residentVisits
}

// Rebuild discards all derived state, including every materialized profile,
// and reseeds from one complete world snapshot.
func (c *Cache) Rebuild(w model.World) {
	nodes := make(map[string]model.NodeRecord, len(w.Nodes))
	for uid, n := range w.Nodes {
		nodes[uid] = n.Clone()
	}
	pods := make(map[string]podMeta, len(w.Pods))
	for uid, p := range w.Pods {
		pods[uid] = podMeta{namespace: p.Namespace, labels: maps.Clone(p.Labels)}
	}
	bindings := make(map[string]model.Binding, len(w.Bindings))
	usage := make(map[string]model.Vector, len(w.Nodes))
	byNode := make(map[string]map[string]struct{}, len(w.Nodes))
	for uid, b := range w.Bindings {
		bindings[uid] = b
		usage[b.NodeUID] = usage[b.NodeUID].Add(b.Requests)
		if byNode[b.NodeUID] == nil {
			byNode[b.NodeUID] = map[string]struct{}{}
		}
		byNode[b.NodeUID][uid] = struct{}{}
	}
	holds := map[string]model.Nomination{}
	for _, n := range w.Nominations {
		if n.State == model.NominationActive {
			holds[n.NodeUID] = n
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.version, c.nodes, c.pods, c.bindings = w.Version, nodes, pods, bindings
	c.usage, c.byNode, c.holds = usage, byNode, holds
	c.groups, c.order, c.residentVisits, c.seeded = map[string]*group{}, nil, 0, true
}

// Apply advances the cache by exactly one committed version.
func (c *Cache) Apply(delta state.VersionDelta) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.applyLocked(delta)
}

func (c *Cache) applyLocked(delta state.VersionDelta) error {
	if delta.Version != c.version+1 {
		return model.Conflict("cache delta does not follow its watermark")
	}
	// Pod metadata settles first so a binding created in the same commit can
	// match it. Termination never changes a resident's namespace or labels, so
	// detaching afterwards still counts it under the same profile.
	for uid, next := range delta.Delta.Pods {
		c.applyPod(uid, next)
	}
	for uid, next := range delta.Delta.Bindings {
		c.applyBinding(uid, next)
	}
	for uid, next := range delta.Delta.Nominations {
		c.applyNomination(uid, next)
	}
	for uid, next := range delta.Delta.Nodes {
		c.applyNode(uid, next)
	}
	c.version = delta.Version
	return nil
}

func (c *Cache) applyPod(uid string, next *model.PodSpec) {
	prior, existed := c.pods[uid]
	if next == nil {
		delete(c.pods, uid)
	} else {
		c.pods[uid] = podMeta{namespace: next.Namespace, labels: maps.Clone(next.Labels)}
	}
	if !existed {
		return
	}
	binding, bound := c.bindings[uid]
	if !bound {
		return
	}
	for _, g := range c.groups {
		zone, eligible := c.eligibleZone(g, binding.NodeUID)
		if !eligible {
			continue
		}
		before, after := g.matches(prior), g.matches(c.pods[uid])
		if before != after {
			if after {
				g.addResident(zone, 1)
			} else {
				g.addResident(zone, -1)
			}
		}
	}
}

func (c *Cache) applyBinding(uid string, next *model.Binding) {
	prior, existed := c.bindings[uid]
	if existed && next != nil && prior.NodeUID == next.NodeUID && prior.Requests == next.Requests {
		// A readiness or status update leaves every count in place.
		c.bindings[uid] = *next
		return
	}
	if existed {
		c.detachBinding(uid, prior)
	}
	if next != nil {
		c.attachBinding(uid, *next)
	}
}

func (c *Cache) attachBinding(uid string, b model.Binding) {
	c.bindings[uid] = b
	c.usage[b.NodeUID] = c.usage[b.NodeUID].Add(b.Requests)
	if c.byNode[b.NodeUID] == nil {
		c.byNode[b.NodeUID] = map[string]struct{}{}
	}
	c.byNode[b.NodeUID][uid] = struct{}{}
	for _, g := range c.groups {
		zone, eligible := c.eligibleZone(g, b.NodeUID)
		if eligible && g.matches(c.pods[uid]) {
			g.addResident(zone, 1)
		}
	}
}

func (c *Cache) detachBinding(uid string, b model.Binding) {
	delete(c.bindings, uid)
	c.usage[b.NodeUID] = c.usage[b.NodeUID].Sub(b.Requests)
	if pods := c.byNode[b.NodeUID]; pods != nil {
		delete(pods, uid)
	}
	for _, g := range c.groups {
		zone, eligible := c.eligibleZone(g, b.NodeUID)
		if eligible && g.matches(c.pods[uid]) {
			g.addResident(zone, -1)
		}
	}
}

func (c *Cache) applyNomination(uid string, next *model.Nomination) {
	prior, existed := c.holds[uid]
	if existed && (next == nil || next.State != model.NominationActive || next.NodeUID != prior.NodeUID) {
		delete(c.holds, prior.NodeUID)
	}
	if next != nil && next.State == model.NominationActive {
		c.holds[next.NodeUID] = *next
	}
}

func (c *Cache) applyNode(uid string, next *model.NodeRecord) {
	prior, existed := c.nodes[uid]
	if next == nil {
		delete(c.nodes, uid)
	} else {
		c.nodes[uid] = *next
	}
	// Membership is per profile; resident moves are per resident of this node.
	// Each resident is inspected once and tested against every materialized
	// profile, so a relabel costs the node's own residents regardless of how
	// many profiles exist.
	type transition struct {
		g      *group
		before bool
		after  bool
	}
	var moves []transition
	for _, g := range c.groups {
		before := existed && prior.Eligible(g.pod)
		after := next != nil && next.Eligible(g.pod)
		if before == after && (!before || prior.Zone == next.Zone) {
			continue
		}
		if before {
			g.addMember(prior.Zone, -1)
		}
		if after {
			g.addMember(next.Zone, 1)
		}
		moves = append(moves, transition{g: g, before: before, after: after})
	}
	if len(moves) == 0 {
		return
	}
	residents := c.byNode[uid]
	for podUID := range residents {
		meta := c.pods[podUID]
		for _, m := range moves {
			was := m.before && m.g.matches(meta)
			now := m.after && m.g.matches(meta)
			if was {
				m.g.addResident(prior.Zone, -1)
			}
			if now {
				m.g.addResident(next.Zone, 1)
			}
		}
	}
	c.residentVisits += len(residents)
}

func (c *Cache) eligibleZone(g *group, nodeUID string) (string, bool) {
	n, found := c.nodes[nodeUID]
	if !found || !n.Eligible(g.pod) {
		return "", false
	}
	return n.Zone, true
}

func groupKey(pod model.PodSpec) string {
	var b strings.Builder
	b.WriteString(pod.Namespace)
	b.WriteByte('|')
	writeSelector(&b, pod.NodeSelector)
	b.WriteByte('|')
	terms := slices.Clone(pod.Tolerates)
	slices.Sort(terms)
	b.WriteString(strings.Join(terms, ","))
	b.WriteByte('|')
	if pod.Spread == nil {
		b.WriteByte('n')
	} else {
		b.WriteByte('s')
		writeSelector(&b, pod.Spread.Selector)
	}
	return b.String()
}

func writeSelector(b *strings.Builder, selector model.Selector) {
	keys := make([]string, 0, len(selector))
	for k := range selector {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for i, k := range keys {
		if i > 0 {
			b.WriteByte('&')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(selector[k])
	}
}

func groupPod(pod model.PodSpec) model.PodSpec {
	g := model.PodSpec{Namespace: pod.Namespace, NodeSelector: maps.Clone(pod.NodeSelector), Tolerates: slices.Clone(pod.Tolerates)}
	if pod.Spread != nil {
		g.Spread = &model.SpreadRule{Selector: maps.Clone(pod.Spread.Selector), MaxSkew: pod.Spread.MaxSkew}
	}
	return g
}

// groupFor returns the materialized profile, building it from the current
// cache state on first use.
func (c *Cache) groupFor(pod model.PodSpec) *group {
	key := groupKey(pod)
	if g, found := c.groups[key]; found {
		return g
	}
	g := &group{pod: groupPod(pod), domains: map[string]Domain{}}
	for _, n := range c.nodes {
		if n.Eligible(g.pod) {
			g.addMember(n.Zone, 1)
		}
	}
	for uid, b := range c.bindings {
		zone, eligible := c.eligibleZone(g, b.NodeUID)
		if eligible && g.matches(c.pods[uid]) {
			g.addResident(zone, 1)
		}
	}
	if len(c.order) >= maxGroups {
		oldest := c.order[0]
		c.order = c.order[1:]
		delete(c.groups, oldest)
	}
	c.groups[key] = g
	c.order = append(c.order, key)
	return g
}

// Plan builds the placement plan from the cache when the cache reflects the
// supplied world watermark. Otherwise it falls back to the full baseline so a
// caller never receives counts from a different version.
func (c *Cache) Plan(w model.World, pod model.PodSpec) Plan {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.seeded || c.version != w.Version {
		return Rank(w, pod)
	}
	g := c.groupFor(pod)
	return planWith(w, pod, g.domains, c.usage, c.holds)
}

// Source supplies whole watermarks and the committed deltas between them.
// *state.Store implements it; tests use a deterministic in-memory source.
type Source interface {
	Snapshot() (model.World, error)
	Deltas(after uint64) ([]state.VersionDelta, uint64, error)
}

// Candidate evaluates one node for the pod against the cache's current
// watermark. It returns false when the cache lags the supplied world, so the
// caller can fall back to the baseline.
func (c *Cache) Candidate(w model.World, pod model.PodSpec, node string) (Candidate, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.seeded || c.version != w.Version {
		return Candidate{}, false
	}
	g := c.groupFor(pod)
	spreads := pod.Spread != nil && pod.Spread.Selector.Matches(pod.Labels)
	return assess(c.nodes, pod, c.holds, node, g.domains, c.usage[node], pod.UID, spreads), true
}

// Sync advances the cache to the source's latest committed version. A seed or a
// missed delta window rebuilds from a snapshot, never from previously derived
// domain populations.
func (c *Cache) Sync(source Source) error {
	for {
		c.mu.Lock()
		seeded, current := c.seeded, c.version
		c.mu.Unlock()
		if !seeded {
			w, err := source.Snapshot()
			if err != nil {
				return err
			}
			c.Rebuild(w)
			return nil
		}
		deltas, latest, err := source.Deltas(current)
		if err != nil {
			return err
		}
		switch {
		case latest == current:
			return nil
		case len(deltas) == 0:
			w, err := source.Snapshot()
			if err != nil {
				return err
			}
			c.Rebuild(w)
			return nil
		}
		c.mu.Lock()
		if c.version != current {
			c.mu.Unlock()
			continue
		}
		ok := true
		for _, delta := range deltas {
			if err := c.applyLocked(delta); err != nil {
				ok = false
				break
			}
		}
		c.mu.Unlock()
		if ok {
			return nil
		}
		w, err := source.Snapshot()
		if err != nil {
			return err
		}
		c.Rebuild(w)
		return nil
	}
}
