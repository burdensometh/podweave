package model

import "slices"

// ParkedIndex groups PARKED queue entries by a probe derived from each pod's
// NodeSelector. A node can only satisfy a pod whose entire NodeSelector is a
// subset of the node's labels, so a pod whose lexicographically smallest
// selector pair is absent from a node can never match that node. Every pod that
// can match is therefore reachable through the bucket named after one of the
// node's own labels (or the empty-selector bucket), which keeps per-node
// candidate enumeration proportional to the pods that could match rather than
// to the whole parked population.
//
// Each pod is filed under exactly one bucket, so buckets are disjoint. The
// index is a derived cache: it never changes scheduling decisions and is
// rebuilt from queue and pod state whenever a fresh store image loads.
type ParkedIndex struct {
	buckets map[string]map[string]struct{}
	probeOf map[string]string
}

// BuildParkedIndex indexes every PARKED entry in the world at the given moment.
func BuildParkedIndex(w World) *ParkedIndex {
	index := &ParkedIndex{buckets: map[string]map[string]struct{}{}, probeOf: map[string]string{}}
	for uid, entry := range w.Queue {
		if entry.State == Parked {
			index.add(uid, w.Pods[uid])
		}
	}
	return index
}

// Clone returns an independent copy so a mutated world copy never shares bucket
// state with the store's live index. A nil index clones to nil.
func (index *ParkedIndex) Clone() *ParkedIndex {
	if index == nil {
		return nil
	}
	next := &ParkedIndex{
		buckets: make(map[string]map[string]struct{}, len(index.buckets)),
		probeOf: make(map[string]string, len(index.probeOf)),
	}
	for key, bucket := range index.buckets {
		copied := make(map[string]struct{}, len(bucket))
		for uid := range bucket {
			copied[uid] = struct{}{}
		}
		next.buckets[key] = copied
	}
	for uid, key := range index.probeOf {
		next.probeOf[uid] = key
	}
	return next
}

// probe is the bucket a pod is filed under: its smallest NodeSelector pair, or
// the empty key when it has no selector. The separator cannot appear inside a
// validated label key or value, so probes never collide across pairs.
func probe(pod PodSpec) string {
	key, value := "", ""
	found := false
	for k, v := range pod.NodeSelector {
		if !found || k < key || k == key && v < value {
			key, value, found = k, v, true
		}
	}
	if !found {
		return ""
	}
	return key + "=" + value
}

func (index *ParkedIndex) add(uid string, pod PodSpec) {
	key := probe(pod)
	bucket := index.buckets[key]
	if bucket == nil {
		bucket = map[string]struct{}{}
		index.buckets[key] = bucket
	}
	bucket[uid] = struct{}{}
	index.probeOf[uid] = key
}

func (index *ParkedIndex) remove(uid string) {
	key, found := index.probeOf[uid]
	if !found {
		return
	}
	delete(index.buckets[key], uid)
	if len(index.buckets[key]) == 0 {
		delete(index.buckets, key)
	}
	delete(index.probeOf, uid)
}

// Update reconciles one pod UID with the world after a committed change. It is
// the single maintenance entry point: a pod that is no longer PARKED leaves the
// index, and a pod that is PARKED under a new NodeSelector is refiled so later
// candidates reflect current conditions.
func (index *ParkedIndex) Update(w World, uid string) {
	entry, found := w.Queue[uid]
	if !found || entry.State != Parked {
		index.remove(uid)
		return
	}
	pod := w.Pods[uid]
	if current, filed := index.probeOf[uid]; filed && current == probe(pod) {
		return
	}
	index.remove(uid)
	index.add(uid, pod)
}

// Candidates returns the sorted UIDs that could match node. It is a superset of
// the pods the node can actually accept; callers must still check state,
// namespace, eligibility, and capacity. A nil node yields every parked UID.
func (index *ParkedIndex) Candidates(node *NodeRecord) []string {
	var out []string
	collect := func(key string) {
		for uid := range index.buckets[key] {
			out = append(out, uid)
		}
	}
	collect("")
	if node == nil {
		for key := range index.buckets {
			collect(key)
		}
	} else {
		for key, value := range node.Labels {
			collect(key + "=" + value)
		}
	}
	slices.Sort(out)
	return out
}

// UseParkedIndex attaches a derived index to a world snapshot. The store owns
// the index and attaches it only to its private working copy during a commit;
// published snapshots carry nil so readers never share mutable bucket state.
func (w *World) UseParkedIndex(index *ParkedIndex) { w.parked = index }

// ParkedCandidates exposes the attached index, if any. The second result is
// false when the world carries no index, so callers fall back to a full scan.
func (w World) ParkedCandidates(node *NodeRecord) ([]string, bool) {
	if w.parked == nil {
		return nil, false
	}
	return w.parked.Candidates(node), true
}

// RebuildParkedIndex derives the index from the world's own queue and pod
// tables. It is the convenience path for callers that do not keep an external
// index, such as tests and replayed images.
func (w *World) RebuildParkedIndex() { w.parked = BuildParkedIndex(*w) }
