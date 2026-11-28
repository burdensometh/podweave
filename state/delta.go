package state

import (
	"reflect"

	"podweave/model"
)

// A nil map value is a deletion. A frame groups changes across all tables.
type Delta struct {
	Nodes        map[string]*model.NodeRecord          `json:"nodes,omitempty"`
	Pods         map[string]*model.PodSpec             `json:"pods,omitempty"`
	PDBs         map[string]*model.PDB                 `json:"pdbs,omitempty"`
	Queue        map[string]*model.QueueEntry          `json:"queue,omitempty"`
	Bindings     map[string]*model.Binding             `json:"bindings,omitempty"`
	Nominations  map[string]*model.Nomination          `json:"nominations,omitempty"`
	Evictions    map[string]*model.EvictionReceipt     `json:"evictions,omitempty"`
	Drains       map[string]*model.Drain               `json:"drains,omitempty"`
	DrainHistory map[string]*[]model.DrainHistoryEntry `json:"drainHistory,omitempty"`
}

func between[T any](old, next map[string]T) map[string]*T {
	var changes map[string]*T
	change := func(key string, value *T) {
		if changes == nil {
			changes = make(map[string]*T)
		}
		changes[key] = value
	}
	for key, value := range next {
		previous, found := old[key]
		if !found || !reflect.DeepEqual(previous, value) {
			change(key, &value)
		}
	}
	for key := range old {
		if _, found := next[key]; !found {
			change(key, nil)
		}
	}
	return changes
}

func diff(old, next model.World) Delta {
	return Delta{
		Nodes:        between(old.Nodes, next.Nodes),
		Pods:         between(old.Pods, next.Pods),
		PDBs:         between(old.PDBs, next.PDBs),
		Queue:        between(old.Queue, next.Queue),
		Bindings:     between(old.Bindings, next.Bindings),
		Nominations:  between(old.Nominations, next.Nominations),
		Evictions:    between(old.Evictions, next.Evictions),
		Drains:       between(old.Drains, next.Drains),
		DrainHistory: between(old.DrainHistory, next.DrainHistory),
	}
}

func merge[T any](dst map[string]T, updates map[string]*T) {
	for key, data := range updates {
		if data == nil {
			delete(dst, key)
		} else {
			dst[key] = *data
		}
	}
}

func (d Delta) Apply(next *model.World) {
	merge(next.Nodes, d.Nodes)
	merge(next.Pods, d.Pods)
	merge(next.PDBs, d.PDBs)
	merge(next.Queue, d.Queue)
	merge(next.Bindings, d.Bindings)
	merge(next.Nominations, d.Nominations)
	merge(next.Evictions, d.Evictions)
	merge(next.Drains, d.Drains)
	merge(next.DrainHistory, d.DrainHistory)
}
