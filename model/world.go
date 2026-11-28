package model

import (
	"maps"
	"slices"
)

type LedgerEntry struct {
	Event       Event  `json:"event"`
	Fingerprint string `json:"fingerprint"`
}

type World struct {
	APIVersion   string                         `json:"apiVersion"`
	Version      uint64                         `json:"resourceVersion"`
	Nodes        map[string]NodeRecord          `json:"nodes"`
	Pods         map[string]PodSpec             `json:"pods"`
	PDBs         map[string]PDB                 `json:"pdbs"`
	Queue        map[string]QueueEntry          `json:"queue"`
	Bindings     map[string]Binding             `json:"bindings"`
	Nominations  map[string]Nomination          `json:"nominations"`
	Evictions    map[string]EvictionReceipt     `json:"evictions"`
	Drains       map[string]Drain               `json:"drains"`
	DrainHistory map[string][]DrainHistoryEntry `json:"drainHistory"`
	Operations   map[string]LedgerEntry         `json:"operations"`
}

func Empty() World {
	return World{
		APIVersion: Version, Nodes: map[string]NodeRecord{}, Pods: map[string]PodSpec{},
		PDBs: map[string]PDB{}, Queue: map[string]QueueEntry{}, Bindings: map[string]Binding{},
		Nominations: map[string]Nomination{}, Evictions: map[string]EvictionReceipt{},
		Drains: map[string]Drain{}, DrainHistory: map[string][]DrainHistoryEntry{}, Operations: map[string]LedgerEntry{},
	}
}

func (w World) Clone() World {
	next := w
	next.Nodes = maps.Clone(w.Nodes)
	for key, n := range next.Nodes {
		next.Nodes[key] = n.Clone()
	}
	next.Pods = maps.Clone(w.Pods)
	for key, p := range next.Pods {
		next.Pods[key] = p.Clone()
	}
	next.PDBs = maps.Clone(w.PDBs)
	for key, p := range next.PDBs {
		p.Selector = maps.Clone(p.Selector)
		next.PDBs[key] = p
	}
	next.Queue = maps.Clone(w.Queue)
	next.Bindings = maps.Clone(w.Bindings)
	next.Nominations = maps.Clone(w.Nominations)
	for key, n := range next.Nominations {
		n.Victims = slices.Clone(n.Victims)
		n.Receipts = slices.Clone(n.Receipts)
		next.Nominations[key] = n
	}
	next.Evictions = maps.Clone(w.Evictions)
	for key, e := range next.Evictions {
		e.Budgets = slices.Clone(e.Budgets)
		next.Evictions[key] = e
	}
	next.Drains = maps.Clone(w.Drains)
	for key, d := range next.Drains {
		d.Evictions = slices.Clone(d.Evictions)
		d.BlockedBy = slices.Clone(d.BlockedBy)
		next.Drains[key] = d
	}
	next.DrainHistory = maps.Clone(w.DrainHistory)
	for key, history := range next.DrainHistory {
		next.DrainHistory[key] = slices.Clone(history)
	}
	next.Operations = maps.Clone(w.Operations)
	return next
}

func (w World) ActiveNomination(node string) (Nomination, bool) {
	for _, n := range w.Nominations {
		if n.State == NominationActive && n.NodeUID == node {
			return n, true
		}
	}
	return Nomination{}, false
}

func (w World) PendingEviction(pod string) (EvictionReceipt, bool) {
	for _, e := range w.Evictions {
		if e.PodUID == pod && e.State == EvictionAccepted {
			return e, true
		}
	}
	return EvictionReceipt{}, false
}

func (w World) Used(node string, removed map[string]bool) Vector {
	var usage Vector
	for uid, b := range w.Bindings {
		if b.NodeUID == node && !removed[uid] {
			usage = usage.Add(b.Requests)
		}
	}
	return usage
}

func (w World) Free(node string, removed map[string]bool, owner string) Vector {
	n := w.Nodes[node]
	free := n.Allocatable.Sub(w.Used(node, removed))
	if hold, exists := w.ActiveNomination(node); exists && hold.PodUID != owner {
		free = free.Sub(hold.Held)
	}
	return free
}
