package inventory

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"time"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
)

type Inventory struct {
	Store *state.Store
	Clock func() time.Time
}

func (i Inventory) now() time.Time {
	if i.Clock != nil {
		return i.Clock().UTC()
	}
	return time.Now().UTC()
}

func (i Inventory) Snapshot() (model.World, error) { return i.Store.Snapshot() }

func (i Inventory) ApplyNode(ctx context.Context, operation string, n model.NodeRecord) (state.Result, error) {
	if err := n.Validate(); err != nil {
		return state.Result{}, err
	}
	if n.Retired {
		return state.Result{}, model.Invalid("use the retirement operation")
	}
	return i.Store.Commit(ctx, state.Command{ID: operation, Kind: "NodeApplied", Subject: n.UID, Value: n}, func(w *model.World, e *model.Event) error {
		prior := w.Nodes[n.UID]
		if prior.ResourceVersion != n.ResourceVersion || prior.Retired {
			return model.Conflict("node version or retired UID")
		}
		if prior.UID != "" && prior.Name != n.Name || n.CordonVersion != 0 && prior.CordonVersion != n.CordonVersion {
			return model.Conflict("node identity or cordon version changed")
		}
		for uid, other := range w.Nodes {
			if uid != n.UID && !other.Retired && other.Name == n.Name {
				return model.Conflict("node name already has a current UID")
			}
		}
		used := w.Used(n.UID, nil)
		if plan, active := w.ActiveNomination(n.UID); active {
			used = used.Add(plan.Held)
		}
		if !n.Allocatable.Fits(used) {
			return model.Conflict("allocatable is less than resident and reserved resources")
		}
		n.CordonVersion = prior.CordonVersion
		// LastHealthAt is owned exclusively by agent heartbeats; inventory writes
		// must preserve the observed deadline even when the client omits it.
		n.LastHealthAt = prior.LastHealthAt
		if reflect.DeepEqual(n, prior) {
			return model.ErrNoChange
		}
		now := i.now()
		n.ResourceVersion = w.Version
		w.Nodes[n.UID] = n.Clone()
		if count := queue.Wake(w, &n, "", "NodeChanged", now); count > 0 {
			e.Reason = fmt.Sprintf("Wake:%d", count)
		}
		return nil
	})
}

type RetireNode struct {
	UID             string `json:"uid"`
	ResourceVersion uint64 `json:"resourceVersion"`
}

func (i Inventory) Retire(ctx context.Context, op string, request RetireNode) (state.Result, error) {
	return i.Store.Commit(ctx, state.Command{ID: op, Kind: "NodeRetired", Subject: request.UID, Value: request}, func(w *model.World, e *model.Event) error {
		n, found := w.Nodes[request.UID]
		if !found {
			return model.ErrNotFound
		}
		if n.ResourceVersion != request.ResourceVersion || n.Retired {
			return model.Conflict("node retirement version")
		}
		if _, active := w.ActiveNomination(n.UID); active {
			return model.Conflict("drain or cancel active reservation before retirement")
		}
		n.Retired, n.Ready = true, false
		n.ResourceVersion = w.Version
		if n.CordonVersion == 0 {
			n.CordonVersion = w.Version
		}
		w.Nodes[n.UID] = n
		e.Reason = "NodeGenerationRetired"
		return nil
	})
}

func (i Inventory) ApplyPod(ctx context.Context, operation string, p model.PodSpec) (state.Result, error) {
	if err := p.Validate(); err != nil {
		return state.Result{}, err
	}
	if p.Terminated {
		return state.Result{}, model.Invalid("termination requires agent confirmation")
	}
	return i.Store.Commit(ctx, state.Command{ID: operation, Kind: "PodApplied", Subject: p.UID, Value: p}, func(w *model.World, e *model.Event) error {
		prior := w.Pods[p.UID]
		if prior.ResourceVersion != p.ResourceVersion || prior.Terminated {
			return model.Conflict("pod version or retired UID")
		}
		if prior.UID != "" && (prior.Name != p.Name || prior.Namespace != p.Namespace) {
			return model.Conflict("pod identity changed")
		}
		for uid, other := range w.Pods {
			if uid != p.UID && !other.Terminated && other.Name == p.Name && other.Namespace == p.Namespace {
				return model.Conflict("pod name already current")
			}
		}
		if reflect.DeepEqual(p, prior) {
			return model.ErrNoChange
		}
		p.ResourceVersion = w.Version
		if err := queue.Admit(w, p); err != nil {
			return err
		}
		w.Pods[p.UID] = p.Clone()
		e.Reason = "QueueAdmitted"
		return nil
	})
}

func (i Inventory) ApplyPDB(ctx context.Context, operation string, p model.PDB) (state.Result, error) {
	if err := p.Validate(); err != nil {
		return state.Result{}, err
	}
	return i.Store.Commit(ctx, state.Command{ID: operation, Kind: "BudgetApplied", Subject: p.UID, Value: p}, func(w *model.World, e *model.Event) error {
		prior := w.PDBs[p.UID]
		if prior.ResourceVersion != p.ResourceVersion {
			return model.Conflict("budget version")
		}
		if prior.UID != "" && (prior.Name != p.Name || prior.Namespace != p.Namespace) {
			return model.Conflict("budget identity changed")
		}
		for uid, other := range w.PDBs {
			if uid != p.UID && other.Name == p.Name && other.Namespace == p.Namespace {
				return model.Conflict("budget name already current")
			}
		}
		if reflect.DeepEqual(p, prior) {
			return model.ErrNoChange
		}
		p.ResourceVersion = w.Version
		p.Selector = maps.Clone(p.Selector)
		w.PDBs[p.UID] = p
		if count := queue.Wake(w, nil, p.Namespace, "BudgetChanged", i.now()); count > 0 {
			e.Reason = fmt.Sprintf("Wake:%d", count)
		}
		return nil
	})
}
