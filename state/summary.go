package state

import (
	"cmp"
	"slices"

	"podweave/model"
)

type Scene struct {
	APIVersion        string                               `json:"apiVersion"`
	ResourceVersion   uint64                               `json:"resourceVersion"`
	WALHead           string                               `json:"walHead"`
	Nodes             int                                  `json:"nodes"`
	Pods              int                                  `json:"pods"`
	Budgets           int                                  `json:"budgets"`
	QueueCounts       map[string]int                       `json:"queueCounts"`
	Bindings          []model.Binding                      `json:"bindings"`
	ActiveNominations []model.Nomination                   `json:"activeNominations"`
	Drains            []model.Drain                        `json:"drains"`
	DrainHistory      map[string][]model.DrainHistoryEntry `json:"drainHistory,omitempty"`
	ReceiptCounts     map[string]int                       `json:"receiptCounts"`
	EventFloor        uint64                               `json:"eventFloor"`
}

func Summarize(image Image) Scene {
	w := image.World
	view := Scene{
		APIVersion: model.Version, ResourceVersion: w.Version, WALHead: image.Head, Nodes: len(w.Nodes), Pods: len(w.Pods), Budgets: len(w.PDBs),
		QueueCounts: map[string]int{}, ReceiptCounts: map[string]int{}, Bindings: []model.Binding{},
		ActiveNominations: []model.Nomination{}, Drains: []model.Drain{}, DrainHistory: w.DrainHistory,
		EventFloor: w.Version - uint64(len(image.Events)),
	}
	for _, q := range w.Queue {
		view.QueueCounts[q.State]++
	}
	for _, b := range w.Bindings {
		view.Bindings = append(view.Bindings, b)
	}
	for _, n := range w.Nominations {
		if n.State == model.NominationActive {
			view.ActiveNominations = append(view.ActiveNominations, n)
		}
	}
	for _, d := range w.Drains {
		view.Drains = append(view.Drains, d)
	}
	for _, r := range w.Evictions {
		view.ReceiptCounts[r.State]++
	}
	slices.SortFunc(view.Bindings, func(a, b model.Binding) int { return cmp.Compare(a.PodUID, b.PodUID) })
	slices.SortFunc(view.ActiveNominations, func(a, b model.Nomination) int { return cmp.Compare(a.PodUID, b.PodUID) })
	slices.SortFunc(view.Drains, func(a, b model.Drain) int { return cmp.Compare(a.NodeUID, b.NodeUID) })
	return view
}
