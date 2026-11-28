package disruption

import (
	"cmp"
	"slices"

	"podweave/model"
	"podweave/topology"
)

// RelocationBatchLimit bounds how many draining residents one plan relocates
// together. Every hard condition below is validated across the whole batch.
const RelocationBatchLimit = 8

// RelocationAssignment is one validated landing for a draining resident.
type RelocationAssignment struct {
	PodUID      string        `json:"podUid"`
	NodeUID     string        `json:"nodeUid,omitempty"`
	NodeVersion uint64        `json:"nodeVersion,omitempty"`
	Zone        string        `json:"zone,omitempty"`
	Reason      string        `json:"reason"`
	Skew        int           `json:"skew,omitempty"`
	Remaining   *model.Vector `json:"remaining,omitempty"`
}

// RelocationPlan is the read-only, batch-wide alternative capacity verdict.
type RelocationPlan struct {
	APIVersion  string                 `json:"apiVersion"`
	Version     uint64                 `json:"resourceVersion"`
	DrainNode   string                 `json:"drainNode"`
	BatchSize   int                    `json:"batchSize"`
	Limit       int                    `json:"batchLimit"`
	Feasible    bool                   `json:"feasible"`
	Assignments []RelocationAssignment `json:"assignments"`
	Budgets     []model.BudgetCheck    `json:"budgets,omitempty"`
	BlockedBy   []string               `json:"blockedBy,omitempty"`
	Reason      string                 `json:"reason"`
}

// relocationBatch accumulates the joint, batch-wide projections. Claims make
// one slot unclaimable by a second replacement; zone moves keep the hard
// spread skew honest after each earlier assignment in the same batch.
type relocationBatch struct {
	drainNode string
	drainZone string
	claimed   map[string]model.Vector
	placed    map[string]string // pod UID -> destination node
}

// matchesSpread mirrors topology.Snapshot.matches: only pods in the same
// namespace carrying labels selected by the owner's spread rule count.
func matchesSpread(owner, pod model.PodSpec) bool {
	return owner.Spread != nil && pod.Namespace == owner.Namespace && owner.Spread.Selector.Matches(pod.Labels)
}

// PlanRelocation evaluates alternative capacity for one drain batch. It is a
// pure read over the supplied snapshot: it never creates evictions, bindings
// or reservations. A plan is feasible only when every resident gets a landing
// that survives the joint hard conditions and the combined PDB budgets. The
// batch is capped by the caller so admission and inspection score the same set.
func PlanRelocation(w model.World, drainNode string, batch []model.Binding) (RelocationPlan, error) {
	if _, found := w.Drains[drainNode]; !found {
		return RelocationPlan{}, model.ErrNotFound
	}
	batch = slices.Clone(batch)
	if len(batch) > RelocationBatchLimit {
		batch = batch[:RelocationBatchLimit]
	}
	rb := relocationBatch{
		drainNode: drainNode, drainZone: w.Nodes[drainNode].Zone,
		claimed: map[string]model.Vector{},
		placed:  map[string]string{},
	}
	for _, n := range w.Nominations {
		if n.State == model.NominationActive {
			rb.claimed[n.NodeUID] = rb.claimed[n.NodeUID].Add(n.Held)
		}
	}
	plan := RelocationPlan{
		APIVersion: model.Version, Version: w.Version, DrainNode: drainNode,
		BatchSize: len(batch), Limit: RelocationBatchLimit,
		Assignments: make([]RelocationAssignment, 0, len(batch)), Reason: "RelocationFits",
	}
	for _, resident := range batch {
		pod := w.Pods[resident.PodUID]
		plan.Assignments = append(plan.Assignments, rb.place(w, pod))
	}
	if !plan.feasible() {
		plan.Reason = plan.firstBlocker()
	}
	// The whole batch is projected out of its current node before the joint
	// budget check, reusing the same ready/held population as a direct eviction.
	victims := make([]string, 0, len(batch))
	for _, resident := range batch {
		victims = append(victims, resident.PodUID)
	}
	checks, blocked := Count(w).Evict(victims)
	plan.Budgets = checks
	if len(blocked) > 0 {
		slices.Sort(blocked)
		plan.BlockedBy = slices.Compact(blocked)
		plan.Reason = "BudgetBlocked"
	}
	if plan.feasible() && len(blocked) == 0 {
		plan.Feasible = true
		plan.Reason = "RelocationFits"
	}
	return plan, nil
}

func (p RelocationPlan) feasible() bool {
	for _, a := range p.Assignments {
		if a.NodeUID == "" {
			return false
		}
	}
	return len(p.Assignments) > 0
}

func (p RelocationPlan) firstBlocker() string {
	for _, a := range p.Assignments {
		if a.NodeUID == "" {
			return a.Reason
		}
	}
	return "NoRelocationFit"
}

// place ranks eligible nodes for one resident while charging every landing
// against the slots, holds and spread already claimed earlier in the batch.
func (rb *relocationBatch) place(w model.World, pod model.PodSpec) RelocationAssignment {
	view := topology.Domains(w, pod)
	type scored struct {
		node      model.NodeRecord
		skew      int
		remaining model.Vector
		reason    string
		feasible  bool
	}
	candidates := make([]scored, 0, len(w.Nodes))
	nodeIDs := make([]string, 0, len(w.Nodes))
	for uid := range w.Nodes {
		nodeIDs = append(nodeIDs, uid)
	}
	slices.Sort(nodeIDs)
	for _, uid := range nodeIDs {
		node := w.Nodes[uid]
		if uid == rb.drainNode {
			continue
		}
		c := scored{node: node}
		c.reason = rb.hardReason(w, pod, node)
		if c.reason == topology.Fits {
			c.skew, c.remaining, c.reason = rb.projection(w, pod, node, view)
		}
		c.feasible = c.reason == topology.Fits
		candidates = append(candidates, c)
	}
	slices.SortFunc(candidates, func(a, b scored) int {
		if a.feasible != b.feasible {
			if a.feasible {
				return -1
			}
			return 1
		}
		if a.feasible {
			if order := cmp.Compare(a.skew, b.skew); order != 0 {
				return order
			}
			if order := model.CompareVector(a.remaining, b.remaining); order != 0 {
				return order
			}
		}
		return cmp.Compare(a.node.UID, b.node.UID)
	})
	for _, c := range candidates {
		if !c.feasible {
			break
		}
		// Claim the landing so later replacements in the same batch cannot
		// take the same slot or spread budget twice.
		rb.claimed[c.node.UID] = rb.claimed[c.node.UID].Add(pod.Requests)
		rb.placed[pod.UID] = c.node.UID
		remaining := c.remaining
		return RelocationAssignment{
			PodUID: pod.UID, NodeUID: c.node.UID, NodeVersion: c.node.ResourceVersion,
			Zone: c.node.Zone, Reason: topology.Fits, Skew: c.skew, Remaining: &remaining,
		}
	}
	reason := "NoRelocationFit"
	for _, c := range candidates {
		if !c.feasible {
			reason = c.reason
			break
		}
	}
	return RelocationAssignment{PodUID: pod.UID, Reason: reason}
}

// hardReason runs the same lifecycle, selector, taint and capacity conditions
// as a direct binding, together with the batch-wide claim and nomination
// holds. Spread is evaluated separately because it needs the joint projection.
func (rb *relocationBatch) hardReason(w model.World, pod model.PodSpec, node model.NodeRecord) string {
	switch {
	case !node.Ready || node.Retired:
		return topology.NodeUnavailable
	case node.CordonVersion != 0:
		return topology.NodeCordoned
	case !pod.NodeSelector.Matches(node.Labels):
		return topology.SelectorMismatch
	case !node.Eligible(pod):
		return topology.UntoleratedTaint
	}
	free := node.Allocatable.Sub(w.Used(node.UID, nil).Add(rb.claimed[node.UID]))
	if !free.Fits(pod.Requests) {
		return topology.InsufficientCapacity
	}
	return topology.Fits
}

// projection returns the capacity remaining once this pod lands, and the
// spread skew measured after the relocation moves. Each replacement removes
// one resident from the cordoned source zone and adds one to its destination,
// mirroring topology's Hypothetical; earlier batch claims are projected the
// same way. A skew beyond MaxSkew is a hard blocker. Capacity on the source
// node stays occupied until termination is observed, exactly like a Rank.
func (rb *relocationBatch) projection(w model.World, pod model.PodSpec, node model.NodeRecord,
	view topology.Snapshot) (int, model.Vector, string) {
	remaining := node.Allocatable.
		Sub(w.Used(node.UID, nil).Add(rb.claimed[node.UID])).
		Sub(pod.Requests)
	if pod.Spread == nil {
		return 0, remaining, topology.Fits
	}
	residents := cloneDomains(view.Domains)
	// Project every earlier batch replacement out of the cordoned source zone
	// and into its destination zone.
	for movedUID, destNode := range rb.placed {
		moved := w.Pods[movedUID]
		if !matchesSpread(pod, moved) {
			continue
		}
		if d, ok := residents[rb.drainZone]; ok {
			d.Resident--
			residents[rb.drainZone] = d
		}
		if zone, ok := view.NodeZones[destNode]; ok {
			d := residents[zone]
			d.Resident++
			residents[zone] = d
		}
	}
	// The current pod is still a resident of the source node: remove it before
	// scoring the candidate destination.
	if matchesSpread(pod, pod) {
		if d, ok := residents[rb.drainZone]; ok {
			d.Resident--
			residents[rb.drainZone] = d
		}
	}
	zone, eligible := view.NodeZones[node.UID]
	if !eligible || !matchesSpread(pod, pod) {
		return 0, remaining, topology.Fits
	}
	floor := residents[zone].Resident
	for _, d := range residents {
		floor = min(floor, d.Resident)
	}
	skew := residents[zone].Resident + 1 - floor
	if skew > pod.Spread.MaxSkew {
		return skew, remaining, topology.SpreadViolation
	}
	return skew, remaining, topology.Fits
}

func cloneDomains(in map[string]topology.Domain) map[string]topology.Domain {
	out := make(map[string]topology.Domain, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
