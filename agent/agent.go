package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"podweave/api"
	"podweave/client"
	"podweave/controller"
	"podweave/model"
)

type Workload interface {
	Done() <-chan struct{}
	Stop()
}

type Factory func(context.Context, model.Binding) (Workload, error)

type Agent struct {
	node      string
	client    *client.Client
	factory   Factory
	processes map[string]running
}

type running struct {
	version uint64
	work    Workload
}

func New(node string, c *client.Client, factory Factory) (*Agent, error) {
	if !model.Token(node) || c == nil || factory == nil {
		return nil, model.Invalid("agent node, client or workload factory")
	}
	return &Agent{node: node, client: c, factory: factory, processes: map[string]running{}}, nil
}

// heartbeat renews the node UID's health lease when one is configured. Nodes
// without a lease keep working under the legacy Ready rule and send nothing.
func (a *Agent) heartbeat(ctx context.Context, node model.NodeRecord) error {
	if !node.HealthLeaseEnabled() {
		return nil
	}
	report := model.NodeHealth{NodeUID: a.node}
	_, err := client.Write(ctx, a.client, http.MethodPost, "/v1/agents/health",
		controller.Operation("health", a.node, node.ResourceVersion, time.Now().UnixNano()), report)
	return err
}

func done(work Workload) bool {
	select {
	case <-work.Done():
		return true
	default:
		return false
	}
}

func (a *Agent) Step(ctx context.Context) error {
	work, err := a.client.Work(ctx, a.node)
	if err != nil {
		return err
	}
	if work.Node.UID != a.node {
		return model.Conflict("work is for a different node")
	}
	// A leased node keeps its agent reporting health even while it is unready or
	// retired; the controller rejects heartbeats for retired UIDs explicitly.
	if err := a.heartbeat(ctx, work.Node); err != nil {
		return err
	}
	residents := make(map[string]model.Binding, len(work.Bindings))
	for _, binding := range work.Bindings {
		if binding.NodeUID != a.node {
			return model.Conflict("binding delivered to the wrong agent")
		}
		residents[binding.PodUID] = binding
	}
	for uid, p := range a.processes {
		if binding, exists := residents[uid]; !exists || binding.ResourceVersion != p.version {
			p.work.Stop()
			if done(p.work) {
				delete(a.processes, uid)
			}
		}
	}
	evicting := make(map[string]bool)
	for _, receipt := range work.Evictions {
		binding, exists := residents[receipt.PodUID]
		if !exists || binding.ResourceVersion != receipt.BindingVersion || receipt.NodeUID != a.node {
			return model.Conflict("eviction and observed binding differ")
		}
		evicting[binding.PodUID] = true
		if err := a.evict(ctx, receipt); err != nil && !errors.Is(err, model.ErrConflict) {
			return err
		}
	}
	if work.Node.Retired || !work.Node.Ready {
		return nil
	}
	for _, binding := range work.Bindings {
		if !evicting[binding.PodUID] {
			if err := a.ensure(ctx, binding); err != nil && !errors.Is(err, model.ErrConflict) {
				return err
			}
		}
	}
	return nil
}

func (a *Agent) ensure(ctx context.Context, b model.Binding) error {
	p, exists := a.processes[b.PodUID]
	if exists {
		if p.version != b.ResourceVersion {
			return nil
		}
		if !done(p.work) {
			if b.Ready {
				return nil
			}
			return a.readiness(ctx, b, true)
		}
		delete(a.processes, b.PodUID)
		if b.Ready {
			return a.readiness(ctx, b, false)
		}
	}
	w, err := a.factory(ctx, b)
	if err != nil {
		return fmt.Errorf("start pod %s: %w", b.PodUID, err)
	}
	a.processes[b.PodUID] = running{b.ResourceVersion, w}
	if b.Ready {
		return nil
	}
	return a.readiness(ctx, b, true)
}

func (a *Agent) readiness(ctx context.Context, b model.Binding, ready bool) error {
	report := model.AgentEvent{
		PodUID: b.PodUID, NodeUID: a.node, BindingVersion: b.ResourceVersion, Ready: ready, ExpectedReadyVersion: b.ReadyVersion,
	}
	_, err := client.Write(ctx, a.client, http.MethodPost, "/v1/agents/report", controller.Operation("readiness", report), report)
	return err
}

func (a *Agent) evict(ctx context.Context, r model.EvictionReceipt) error {
	if r.DispatchedVersion == 0 {
		_, err := client.Write(ctx, a.client, http.MethodPost, "/v1/agents/dispatch",
			controller.Operation("dispatch", a.node, r.ID), api.Dispatch{NodeUID: a.node, EvictionID: r.ID})
		if err != nil {
			return err
		}
	}
	if p, exists := a.processes[r.PodUID]; exists && p.version == r.BindingVersion {
		p.work.Stop()
		if !done(p.work) {
			return nil
		}
		delete(a.processes, r.PodUID)
	}
	report := model.AgentEvent{PodUID: r.PodUID, NodeUID: a.node, BindingVersion: r.BindingVersion, EvictionID: r.ID, Terminated: true}
	_, err := client.Write(ctx, a.client, http.MethodPost, "/v1/agents/report", controller.Operation("termination", report), report)
	return err
}

func (a *Agent) Run(ctx context.Context, interval time.Duration, report func(error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := a.Step(ctx); err != nil && report != nil && ctx.Err() == nil {
			report(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (a *Agent) Close(ctx context.Context) error {
	for _, p := range a.processes {
		p.work.Stop()
	}
	for uid, p := range a.processes {
		select {
		case <-p.work.Done():
			delete(a.processes, uid)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}
