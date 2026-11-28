package api

import (
	"cmp"
	"context"
	"net/http"
	"slices"

	"podweave/binding"
	"podweave/disruption"
	"podweave/model"
	"podweave/queue"
	"podweave/state"
	"podweave/topology"
)

type List[T any] struct {
	APIVersion string `json:"apiVersion"`
	Version    uint64 `json:"resourceVersion"`
	Items      []T    `json:"items"`
}

func list[T any](version uint64, items []T) List[T] {
	if items == nil {
		items = []T{}
	}
	return List[T]{APIVersion: model.Version, Version: version, Items: items}
}

type InventoryView struct {
	APIVersion string                      `json:"apiVersion"`
	Version    uint64                      `json:"resourceVersion"`
	Nodes      map[string]model.NodeRecord `json:"nodes"`
	Pods       map[string]model.PodSpec    `json:"pods"`
	PDBs       map[string]model.PDB        `json:"pdbs"`
}

func (a *App) inventory(out http.ResponseWriter, _ *http.Request) {
	w, err := a.Inventory.Snapshot()
	respond(out, InventoryView{model.Version, w.Version, w.Nodes, w.Pods, w.PDBs}, err)
}

func (a *App) budgets(out http.ResponseWriter, _ *http.Request) {
	w, err := a.Store.Snapshot()
	respond(out, list(w.Version, disruption.Count(w).Current()), err)
}

type QueueView struct {
	List[model.QueueEntry]
	Namespaces []queue.NamespaceUsage `json:"namespaces"`
}

func (a *App) queueStatus(out http.ResponseWriter, _ *http.Request) {
	w, err := a.Store.Snapshot()
	respond(out, QueueView{list(w.Version, queue.Ordered(w)), queue.Accounting(w, a.Queue.Policy, a.Scheduler.Clock.Now())}, err)
}

type PlanView struct {
	Placement  topology.Plan              `json:"placement"`
	Preemption *disruption.PreemptionPlan `json:"preemption,omitempty"`
}

func (a *App) plan(out http.ResponseWriter, r *http.Request) {
	w, err := a.Store.Snapshot()
	if err != nil {
		problem(out, err, 0)
		return
	}
	pod, found := w.Pods[r.PathValue("pod")]
	if !found || pod.Terminated {
		problem(out, model.ErrNotFound, 0)
		return
	}
	view := PlanView{Placement: topology.Rank(w, pod)}
	if view.Placement.Selected == nil && w.Queue[pod.UID].State != model.Bound {
		plan := disruption.Plan(w, pod)
		view.Preemption = &plan
	}
	jsonResponse(out, http.StatusOK, view)
}

func (a *App) bindings(out http.ResponseWriter, _ *http.Request) {
	w, err := a.Store.Snapshot()
	items := make([]model.Binding, 0, len(w.Bindings))
	for _, b := range w.Bindings {
		items = append(items, b)
	}
	slices.SortFunc(items, func(a, b model.Binding) int { return cmp.Compare(a.PodUID, b.PodUID) })
	respond(out, list(w.Version, items), err)
}

func (a *App) capacity(out http.ResponseWriter, r *http.Request) {
	w, err := a.Store.Snapshot()
	if err != nil {
		problem(out, err, 0)
		return
	}
	result, err := binding.CapacityView(w, r.PathValue("node"))
	respond(out, result, err)
}

func (a *App) nominations(out http.ResponseWriter, _ *http.Request) {
	w, err := a.Store.Snapshot()
	items := make([]model.Nomination, 0, len(w.Nominations))
	for _, n := range w.Nominations {
		items = append(items, n)
	}
	slices.SortFunc(items, func(a, b model.Nomination) int { return cmp.Compare(a.PodUID, b.PodUID) })
	respond(out, list(w.Version, items), err)
}

type CancelRequest struct {
	PodUID       string `json:"podUid"`
	NominationID string `json:"nominationId"`
}

func (a *App) cancel(ctx context.Context, op string, request CancelRequest) (state.Result, error) {
	return a.Planner.Cancel(ctx, op, request.PodUID, request.NominationID, "OperatorCancelled", a.Scheduler.Clock.Now())
}

func (a *App) startDrain(ctx context.Context, op string, request disruption.DrainRequest) (state.Result, error) {
	return a.Planner.StartDrain(ctx, op, request, a.Scheduler.Clock.Now())
}

func (a *App) abortDrain(ctx context.Context, op string, request disruption.DrainAbortRequest) (state.Result, error) {
	return a.Planner.AbortDrain(ctx, op, request)
}

func (a *App) drain(out http.ResponseWriter, r *http.Request) {
	w, err := a.Store.Snapshot()
	if err != nil {
		problem(out, err, 0)
		return
	}
	drain, exists := w.Drains[r.PathValue("node")]
	if !exists {
		problem(out, model.ErrNotFound, 0)
		return
	}
	jsonResponse(out, http.StatusOK, drain)
}

type DrainGenerationView struct {
	Generation     uint64   `json:"generation"`
	Phase          string   `json:"phase"`
	StartOperation string   `json:"startOperation"`
	CordonVersion  uint64   `json:"cordonVersion"`
	AbortOperation string   `json:"abortOperation,omitempty"`
	AbortVersion   uint64   `json:"abortVersion,omitempty"`
	Evictions      []string `json:"evictions"`
	Current        bool     `json:"current"`
}

type DrainHistoryView struct {
	APIVersion  string                `json:"apiVersion"`
	Version     uint64                `json:"resourceVersion"`
	NodeUID     string                `json:"nodeUid"`
	Generations []DrainGenerationView `json:"generations"`
}

func (a *App) drainHistory(out http.ResponseWriter, r *http.Request) {
	w, err := a.Store.Snapshot()
	if err != nil {
		problem(out, err, 0)
		return
	}
	node := r.PathValue("node")
	if _, exists := w.Nodes[node]; !exists {
		problem(out, model.ErrNotFound, 0)
		return
	}
	view := DrainHistoryView{APIVersion: model.Version, Version: w.Version, NodeUID: node, Generations: []DrainGenerationView{}}
	for _, h := range w.DrainHistory[node] {
		entry := DrainGenerationView{
			Generation: h.Generation, Phase: h.Phase, StartOperation: h.StartOperation,
			CordonVersion: h.CordonVersion, Evictions: h.Evictions,
		}
		if h.Phase == model.DrainAborted {
			entry.AbortOperation, entry.AbortVersion = h.AbortOperation, h.AbortVersion
		}
		view.Generations = append(view.Generations, entry)
	}
	if current, exists := w.Drains[node]; exists {
		entry := DrainGenerationView{
			Generation: current.Generation, Phase: current.Phase, StartOperation: current.Operation,
			CordonVersion: current.CordonVersion, Evictions: current.Evictions, Current: true,
		}
		if current.Phase == model.DrainAborted {
			entry.AbortOperation, entry.AbortVersion = current.AbortOperation, current.AbortVersion
		}
		view.Generations = append(view.Generations, entry)
	}
	slices.SortFunc(view.Generations, func(a, b DrainGenerationView) int { return cmp.Compare(a.Generation, b.Generation) })
	jsonResponse(out, http.StatusOK, view)
}

func evictionList(w model.World, node string, active bool) []model.EvictionReceipt {
	items := []model.EvictionReceipt{}
	for _, e := range w.Evictions {
		if node != "" && e.NodeUID != node || active && e.State != model.EvictionAccepted {
			continue
		}
		items = append(items, e)
	}
	slices.SortFunc(items, func(a, b model.EvictionReceipt) int {
		if version := cmp.Compare(a.AcceptedVersion, b.AcceptedVersion); version != 0 {
			return version
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return items
}

func (a *App) evictions(out http.ResponseWriter, r *http.Request) {
	w, err := a.Store.Snapshot()
	respond(out, list(w.Version, evictionList(w, r.URL.Query().Get("node"), false)), err)
}

type Work struct {
	APIVersion string                  `json:"apiVersion"`
	Version    uint64                  `json:"resourceVersion"`
	Node       model.NodeRecord        `json:"node"`
	Bindings   []model.Binding         `json:"bindings"`
	Evictions  []model.EvictionReceipt `json:"evictions"`
}

func (a *App) work(out http.ResponseWriter, r *http.Request) {
	w, err := a.Store.Snapshot()
	if err != nil {
		problem(out, err, 0)
		return
	}
	node, found := w.Nodes[r.PathValue("node")]
	if !found {
		problem(out, model.ErrNotFound, 0)
		return
	}
	jsonResponse(out, http.StatusOK, Work{
		APIVersion: model.Version, Version: w.Version, Node: node,
		Bindings: disruption.Residents(w, node.UID), Evictions: evictionList(w, node.UID, true),
	})
}

type Dispatch struct {
	NodeUID    string `json:"nodeUid"`
	EvictionID string `json:"evictionId"`
}

func (a *App) dispatch(ctx context.Context, op string, request Dispatch) (state.Result, error) {
	return a.Planner.Dispatch(ctx, op, request.NodeUID, request.EvictionID)
}
