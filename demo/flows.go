package demo

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"podweave/agent"
	"podweave/api"
	"podweave/client"
	"podweave/disruption"
	"podweave/inventory"
	"podweave/model"
)

var nodes = []string{"a-1", "a-2", "b-1", "b-2", "c-1", "c-2"}

func (s *scenario) populate(ctx context.Context, factory agent.Factory) error {
	for _, uid := range nodes {
		pool := "general"
		if uid == "a-2" {
			pool = "target"
		}
		n := model.NodeRecord{UID: uid, Name: uid, Zone: "zone-" + uid[:1], Ready: true,
			Labels: model.Selector{"pool": pool, "pin": uid}, Allocatable: model.Vector{CPU: 2000, Memory: 2 << 30, Slots: 2}}
		if _, err := client.Write(ctx, s.client, http.MethodPut, "/v1/nodes", "node-"+uid, n); err != nil {
			return err
		}
		a, err := agent.New(uid, s.client, factory)
		if err != nil {
			return err
		}
		s.agents = append(s.agents, a)
	}
	group := model.Selector{"app": "spread"}
	for _, uid := range []string{"spread-1", "spread-2", "spread-3"} {
		spec := pod(uid, 1, 400, model.Selector{"pool": "general"}, group)
		spec.Spread = &model.SpreadRule{Selector: group, MaxSkew: 1}
		if err := s.putPod(ctx, spec); err != nil {
			return err
		}
	}
	view, err := s.pump(ctx, "spread ready across zones", true, true, func(w model.World) bool {
		return w.Bindings["spread-1"].Ready && w.Bindings["spread-2"].Ready && w.Bindings["spread-3"].Ready
	})
	if err != nil {
		return err
	}
	zoneMap := map[string]string{}
	for _, uid := range []string{"spread-1", "spread-2", "spread-3"} {
		node := view.Nodes[view.Bindings[uid].NodeUID]
		zoneMap[node.Zone] = uid
	}
	if len(zoneMap) != 3 {
		return fmt.Errorf("expected 3 placement domains, got %v", zoneMap)
	}
	s.note("place", zoneMap)
	if err = s.putPod(ctx, pod("sidecar", 1, 400, model.Selector{"pin": "b-1"}, model.Selector{"app": "sidecar"})); err != nil {
		return err
	}
	for _, uid := range []string{"low-1", "low-2"} {
		labels := model.Selector{"app": "victims"}
		if uid == "low-2" {
			labels["batch"] = "yes"
		}
		if err = s.putPod(ctx, pod(uid, 0, 1000, model.Selector{"pool": "target"}, labels)); err != nil {
			return err
		}
	}
	world, err := s.pump(ctx, "victims and sidecar ready", true, true, func(w model.World) bool {
		return w.Bindings["low-1"].Ready && w.Bindings["low-2"].Ready && w.Bindings["sidecar"].Ready
	})
	if err != nil {
		return err
	}
	if world.Bindings["spread-2"].NodeUID != "b-1" || world.Bindings["sidecar"].NodeUID != "b-1" {
		return fmt.Errorf("b-1 did not get both drain fixtures")
	}
	return nil
}

func pod(uid string, priority int, cpu int64, node, labels model.Selector) model.PodSpec {
	return model.PodSpec{UID: uid, Name: uid, Namespace: "demo", Priority: priority,
		Requests: model.Vector{CPU: cpu, Memory: 128 << 20, Slots: 1}, NodeSelector: node, Labels: labels}
}

func (s *scenario) putPod(ctx context.Context, p model.PodSpec) error {
	_, err := client.Write(ctx, s.client, http.MethodPut, "/v1/pods", "pod-"+p.UID, p)
	return err
}

func (s *scenario) budget(ctx context.Context, operation, name string, version uint64, selector model.Selector, floor int) (uint64, error) {
	result, err := client.Write(ctx, s.client, http.MethodPut, "/v1/pdbs", operation, model.PDB{
		UID: name, Name: name, Namespace: "demo", ResourceVersion: version, Selector: selector, MinAvailable: floor,
	})
	return result.Event.Version, err
}

func (s *scenario) preempt(ctx context.Context) error {
	group := model.Selector{"app": "victims"}
	budgetVersion, err := s.budget(ctx, "budget-create", "main", 0, group, 2)
	if err != nil {
		return err
	}
	if _, err = s.budget(ctx, "budget-overlap", "batch", 0, model.Selector{"batch": "yes"}, 0); err != nil {
		return err
	}
	if err = s.putPod(ctx, pod("high", 100, 2000, model.Selector{"pool": "target"}, model.Selector{"app": "critical"})); err != nil {
		return err
	}
	blocked, err := s.pump(ctx, "budget postponement", true, false, func(w model.World) bool {
		return w.Queue["high"].State == model.Parked
	})
	if err != nil {
		return err
	}
	if blocked.Queue["high"].Reason != "BudgetBlocked" || len(blocked.Evictions) != 0 {
		return fmt.Errorf("budget should block before any eviction")
	}
	s.note("admit", blocked.Queue["high"])
	if err = s.capture(ctx, "parked", true); err != nil {
		return err
	}
	if _, err = s.budget(ctx, "budget-relax", "main", budgetVersion, group, 0); err != nil {
		return err
	}
	active, err := s.pump(ctx, "nomination active", true, false, func(w model.World) bool { return w.Nominations["high"].State == model.NominationActive })
	if err != nil {
		return err
	}
	n := active.Nominations["high"]
	if len(n.Victims) != 2 || n.NodeUID != "a-2" || len(active.Evictions[n.Receipts[0]].Budgets) != 2 {
		return fmt.Errorf("nomination does not retain both overlapping budget checks")
	}
	s.note("preempt-reserved", n)
	if err = s.capture(ctx, "active-nomination", false); err != nil {
		return err
	}
	if err = s.restart(); err != nil {
		return err
	}
	reread, err := s.snapshot()
	if err != nil {
		return err
	}
	if reread.Nominations["high"].ID != n.ID || len(reread.Bindings) != len(active.Bindings) {
		return fmt.Errorf("restart lost reservation or prematurely released resources")
	}
	finished, err := s.pump(ctx, "victims terminate then nominated binding", true, true, func(w model.World) bool { return w.Bindings["high"].Ready })
	if err != nil {
		return err
	}
	if finished.Nominations["high"].State != model.NominationBound || finished.Bindings["high"].NodeUID != n.NodeUID {
		return fmt.Errorf("unexpected reservation consumption")
	}
	for _, id := range n.Receipts {
		if finished.Evictions[id].State != model.EvictionTerminated {
			return fmt.Errorf("not all victims acknowledged termination")
		}
	}
	s.note("preempt-bound", finished.Bindings["high"])
	return nil
}

func (s *scenario) drain(ctx context.Context) error {
	w, err := s.snapshot()
	if err != nil {
		return err
	}
	node := w.Nodes["b-1"]
	if _, err = client.Write(ctx, s.client, http.MethodPost, "/v1/drains", "operator-drain", disruption.DrainRequest{
		NodeUID: node.UID, NodeVersion: node.ResourceVersion,
	}); err != nil {
		return err
	}
	start, err := s.pump(ctx, "first drain accepted", true, false, func(w model.World) bool { return len(w.Drains[node.UID].Evictions) == 1 })
	if err != nil {
		return err
	}
	firstID := start.Drains[node.UID].Evictions[0]
	_, err = s.pump(ctx, "first drain victim terminated", false, true, func(w model.World) bool {
		return w.Evictions[firstID].State == model.EvictionTerminated
	})
	if err != nil {
		return err
	}
	partial, err := s.pump(ctx, "second drain accepted", true, false, func(w model.World) bool { return len(w.Drains[node.UID].Evictions) == 2 })
	if err != nil {
		return err
	}
	if partial.Drains[node.UID].Phase != model.DrainWaiting || partial.Used(node.UID, nil).Slots != 1 {
		return fmt.Errorf("partial drain prematurely released a pod")
	}
	s.note("drain-partial", partial.Drains[node.UID])
	if err = s.capture(ctx, "partial-drain", true); err != nil {
		return err
	}
	if err = s.restart(); err != nil {
		return err
	}
	finished, err := s.pump(ctx, "drain finishes after agent acknowledgements", true, true, func(w model.World) bool {
		return w.Drains[node.UID].Phase == model.DrainCompleted
	})
	if err != nil {
		return err
	}
	if finished.Used(node.UID, nil) != (model.Vector{}) || finished.Nodes[node.UID].CordonVersion == 0 {
		return fmt.Errorf("drain completion without an empty cordoned node")
	}
	s.note("drain-completed", finished.Drains[node.UID])
	return nil
}

func (s *scenario) abortAndRedrain(ctx context.Context) error {
	w, err := s.snapshot()
	if err != nil {
		return err
	}
	node := w.Nodes["b-1"]
	if node.CordonVersion == 0 || w.Drains["b-1"].Phase != model.DrainCompleted {
		return fmt.Errorf("flow must start from a completed drain")
	}
	if _, err = client.Write(ctx, s.client, http.MethodPost, "/v1/nodes/uncordon", "operator-uncordon", inventory.UncordonNode{
		UID: node.UID, ResourceVersion: node.ResourceVersion,
	}); err != nil {
		return err
	}
	if err = s.putPod(ctx, pod("reflow", 2, 400, model.Selector{"pin": "b-1"}, model.Selector{"app": "reflow"})); err != nil {
		return err
	}
	bound, err := s.pump(ctx, "reflow scheduled after reopen", true, true, func(w model.World) bool {
		b, ok := w.Bindings["reflow"]
		return ok && b.Ready && b.NodeUID == "b-1"
	})
	if err != nil {
		return err
	}
	if bound.Nodes["b-1"].CordonVersion != 0 {
		return fmt.Errorf("completed drain did not leave a schedulable node")
	}
	if _, err = client.Write(ctx, s.client, http.MethodPost, "/v1/drains", "operator-redrain", disruption.DrainRequest{
		NodeUID: node.UID, NodeVersion: bound.Nodes["b-1"].ResourceVersion,
	}); err != nil {
		return err
	}
	redrain, err := s.pump(ctx, "second generation accepted one eviction", true, false, func(w model.World) bool {
		return len(w.Drains["b-1"].Evictions) == 1
	})
	if err != nil {
		return err
	}
	current := redrain.Drains["b-1"]
	if current.Generation != 2 || current.Phase != model.DrainWaiting {
		return fmt.Errorf("redrain did not open a second generation: %+v", current)
	}
	evictionID := current.Evictions[0]
	stale, err := client.Write(ctx, s.client, http.MethodPost, "/v1/drains/abort", "stale-abort", disruption.DrainAbortRequest{
		NodeUID: node.UID, Generation: 1,
	})
	if !errors.Is(err, model.ErrConflict) || stale.Event.Version != 0 {
		return fmt.Errorf("stale generation abort should conflict, got %+v %v", stale, err)
	}
	if _, err = client.Write(ctx, s.client, http.MethodPost, "/v1/drains/abort", "operator-abort", disruption.DrainAbortRequest{
		NodeUID: node.UID, Generation: current.Generation,
	}); err != nil {
		return err
	}
	aborted, err := s.pump(ctx, "drain aborted and node reopened", true, true, func(w model.World) bool {
		return w.Drains["b-1"].Phase == model.DrainAborted && w.Nodes["b-1"].CordonVersion == 0
	})
	if err != nil {
		return err
	}
	d := aborted.Drains["b-1"]
	receipt := aborted.Evictions[evictionID]
	if receipt.State != model.EvictionCancelled || receipt.DispatchedVersion != 0 || receipt.FinishedVersion == 0 {
		return fmt.Errorf("undispatched eviction was not withdrawn: %+v", receipt)
	}
	binding := aborted.Bindings["reflow"]
	if binding.NodeUID != "b-1" {
		return fmt.Errorf("abort removed the surviving resident binding")
	}
	used := aborted.Used("b-1", nil)
	if used.Slots != 1 || !aborted.Nodes["b-1"].Allocatable.Fits(used) {
		return fmt.Errorf("reopened node lost its resident resource accounting: %+v", used)
	}
	if err = s.capture(ctx, "aborted-drain", true); err != nil {
		return err
	}
	history, err := client.Get[api.DrainHistoryView](ctx, s.client, "/v1/drains/b-1/history")
	if err != nil {
		return err
	}
	if len(history.Generations) != 2 || history.Generations[0].Generation != 1 ||
		history.Generations[0].Phase != model.DrainCompleted ||
		history.Generations[1].Generation != 2 || history.Generations[1].Phase != model.DrainAborted {
		return fmt.Errorf("drain generations are not queryable: %+v", history)
	}
	if err = s.restart(); err != nil {
		return err
	}
	replayed, err := s.snapshot()
	if err != nil {
		return err
	}
	if replayed.Drains["b-1"].Phase != model.DrainAborted || replayed.Evictions[evictionID].State != model.EvictionCancelled {
		return fmt.Errorf("restart lost the aborted generation")
	}
	node = replayed.Nodes["b-1"]
	if _, err = client.Write(ctx, s.client, http.MethodPost, "/v1/drains", "operator-final-drain", disruption.DrainRequest{
		NodeUID: node.UID, NodeVersion: node.ResourceVersion,
	}); err != nil {
		return err
	}
	finished, err := s.pump(ctx, "third generation drains the surviving resident", true, true, func(w model.World) bool {
		return w.Drains["b-1"].Phase == model.DrainCompleted
	})
	if err != nil {
		return err
	}
	final := finished.Drains["b-1"]
	archived := finished.DrainHistory["b-1"]
	if final.Generation != 3 || len(archived) != 2 ||
		archived[0].Generation != 1 || archived[0].Phase != model.DrainCompleted ||
		archived[1].Generation != 2 || archived[1].Phase != model.DrainAborted {
		return fmt.Errorf("redrain did not archive prior generations: %+v history %+v", final, archived)
	}
	if finished.Used("b-1", nil) != (model.Vector{}) {
		return fmt.Errorf("final drain still holds resident resources")
	}
	s.note("abort-redrain", map[string]any{
		"abortedGeneration": d.Generation,
		"withdrawnReceipt":  evictionID,
		"finalGeneration":   final.Generation,
		"history":           history.Generations,
	})
	return nil
}

func (s *scenario) exportFinal(ctx context.Context) error {
	bindings, err := client.Get[api.List[model.Binding]](ctx, s.client, "/v1/bindings")
	if err != nil {
		return err
	}
	receipts, err := client.Get[api.List[model.EvictionReceipt]](ctx, s.client, "/v1/evictions")
	if err != nil {
		return err
	}
	terminated := 0
	for _, r := range receipts.Items {
		switch r.State {
		case model.EvictionTerminated:
			terminated++
		case model.EvictionCancelled:
			if r.DispatchedVersion != 0 {
				return fmt.Errorf("cancelled receipt %s kept a dispatch record", r.ID)
			}
		default:
			return fmt.Errorf("final eviction ledger still accepts work: %s", r.ID)
		}
	}
	if len(receipts.Items) != 6 || terminated != 5 {
		return fmt.Errorf("final eviction ledger is incomplete: %d receipts, %d terminated", len(receipts.Items), terminated)
	}
	if err = s.write("bindings.v1.json", bindings); err != nil {
		return err
	}
	if err = s.write("evictions.v1.json", receipts); err != nil {
		return err
	}
	watch, err := s.client.Watch(ctx, 0)
	if err != nil {
		return err
	}
	defer watch.Close()
	events := make([]model.Event, 0, bindings.Version)
	for v := uint64(0); v < bindings.Version; v++ {
		ev, err := watch.Next()
		if err != nil {
			return err
		}
		events = append(events, ev)
	}
	if !strings.HasPrefix(events[0].Kind, "Node") {
		return fmt.Errorf("first watch event did not retain origin")
	}
	if err = s.write("events.v1.json", events); err != nil {
		return err
	}
	if err := s.exportAudit(ctx, bindings.Version, receipts.Items); err != nil {
		return err
	}
	return s.capture(ctx, "final", true)
}
