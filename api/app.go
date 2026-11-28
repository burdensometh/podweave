package api

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"podweave/binding"
	"podweave/controller"
	"podweave/disruption"
	"podweave/inventory"
	"podweave/queue"
	"podweave/state"
	"podweave/topology"
)

type App struct {
	Inventory inventory.Inventory
	Binder    binding.Binder
	Planner   disruption.Planner
	Queue     queue.Queue
	Scheduler controller.Controller
	Store     *state.Store
	Config    Config
	Topology  *topology.Cache
}

type Options struct {
	Clock           controller.Clock
	StateHooks      state.Hooks
	ControllerHooks controller.Hooks
}

func Open(cfg Config, opts Options) (*App, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	store, err := state.Open(cfg.StateDirectory, state.Options{Retention: cfg.EventRetention, Hooks: opts.StateHooks})
	if err != nil {
		return nil, err
	}
	clk := opts.Clock
	if clk == nil {
		clk = controller.SystemClock{}
	}
	policy := cfg.QueuePolicy()
	cache := topology.NewCache()
	app := &App{
		Inventory: inventory.Inventory{Store: store}, Binder: binding.Binder{Store: store},
		Planner: disruption.Planner{Store: store, Policy: policy}, Queue: queue.Queue{Store: store, Policy: policy},
		Store: store, Config: cfg, Topology: cache,
	}
	app.Scheduler = controller.Controller{Store: store, Queue: app.Queue, Binder: app.Binder, Planner: app.Planner,
		Clock: clk, Owner: "podweave-scheduler", Hooks: opts.ControllerHooks, Topology: cache}
	return app, nil
}

func (a *App) Close() error { return a.Store.Close() }

func (a *App) Serve(ctx context.Context, listener net.Listener, report func(error)) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	daemon := &http.Server{
		Handler: a.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second,
		MaxHeaderBytes: 32 << 10, BaseContext: func(net.Listener) context.Context { return ctx },
	}
	httpDone := make(chan error, 1)
	go func() { httpDone <- daemon.Serve(listener) }()
	schedulingDone := make(chan struct{})
	go func() {
		defer close(schedulingDone)
		a.Scheduler.Run(ctx, time.Duration(a.Config.SchedulerIntervalMS)*time.Millisecond, report)
	}()
	var result error
	select {
	case <-ctx.Done():
	case err := <-httpDone:
		if !errors.Is(err, http.ErrServerClosed) {
			result = err
		}
	}
	cancel()
	wait, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	if err := daemon.Shutdown(wait); err != nil {
		result = errors.Join(result, err, daemon.Close())
	}
	<-schedulingDone
	return result
}
