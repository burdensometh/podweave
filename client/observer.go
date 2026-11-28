package client

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"podweave/api"
	"podweave/model"
	"podweave/state"
)

type Stream interface {
	Next() (model.Event, error)
	Close() error
}

type InventorySource interface {
	List(context.Context) (api.InventoryView, error)
	OpenWatch(context.Context, uint64) (Stream, error)
	ListScoped(context.Context, state.Filter) (api.InventoryView, error)
	OpenScopedWatch(context.Context, uint64, state.Filter) (Stream, error)
}

func (c *Client) List(ctx context.Context) (api.InventoryView, error) {
	return Get[api.InventoryView](ctx, c, "/v1/inventory")
}

func (c *Client) OpenWatch(ctx context.Context, version uint64) (Stream, error) {
	return c.Watch(ctx, version)
}

// ListScoped fetches a consistent inventory view for the same namespace and
// resource categories used by a filtered watch.
func (c *Client) ListScoped(ctx context.Context, filter state.Filter) (api.InventoryView, error) {
	query := url.Values{}
	if filter.Namespace != "" {
		query.Set("namespace", filter.Namespace)
	}
	if len(filter.Kinds) > 0 {
		query.Set("kinds", strings.Join(filter.Kinds, ","))
	}
	path := "/v1/inventory"
	if len(query) > 0 {
		path += "?" + query.Encode()
	}
	return Get[api.InventoryView](ctx, c, path)
}

func (c *Client) OpenScopedWatch(ctx context.Context, version uint64, filter state.Filter) (Stream, error) {
	return c.WatchFiltered(ctx, version, filter)
}

type InventoryObservation struct {
	Inventory api.InventoryView `json:"inventory"`
	Trigger   *model.Event      `json:"trigger,omitempty"`
	Relist    bool              `json:"relist"`
}

type Observer struct {
	Source InventorySource
	Retry  time.Duration
	// Filter optionally scopes the observation to one namespace and resource
	// categories. The zero value keeps the original unfiltered v1 behavior.
	Filter  state.Filter
	Observe func(InventoryObservation) error
	Warn    func(error)
}

type observerState struct {
	version uint64
	hasList bool
}

type deliveryError struct{ err error }

func (e deliveryError) Error() string { return e.err.Error() }
func (e deliveryError) Unwrap() error { return e.err }

func (o Observer) Run(ctx context.Context) error {
	if o.Source == nil || o.Observe == nil || o.Retry < time.Millisecond {
		return model.Invalid("observer source, callback or retry duration")
	}
	var current observerState
	for ctx.Err() == nil {
		err := o.follow(ctx, &current)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var delivery deliveryError
		if errors.As(err, &delivery) {
			return delivery.err
		}
		if o.Warn != nil {
			o.Warn(err)
		}
		timer := time.NewTimer(o.Retry)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

func changesInventory(kind string) bool {
	switch kind {
	case "NodeApplied", "NodeRetired", "PodApplied", "BudgetApplied", "TerminationObserved", "DrainStarted":
		return true
	}
	return false
}

func (o Observer) scoped() bool { return o.Filter.Namespace != "" || !o.Filter.All() }

func (o Observer) list(ctx context.Context) (api.InventoryView, error) {
	view, err := func() (api.InventoryView, error) {
		if o.scoped() {
			return o.Source.ListScoped(ctx, o.Filter)
		}
		return o.Source.List(ctx)
	}()
	if err != nil {
		return view, err
	}
	if view.APIVersion != model.Version || view.Nodes == nil || view.Pods == nil || view.PDBs == nil {
		return view, model.Invalid("incomplete inventory view")
	}
	return view, nil
}

func (o Observer) openWatch(ctx context.Context, version uint64) (Stream, error) {
	if o.scoped() {
		return o.Source.OpenScopedWatch(ctx, version, o.Filter)
	}
	return o.Source.OpenWatch(ctx, version)
}

func (o Observer) follow(ctx context.Context, current *observerState) error {
	view, err := o.list(ctx)
	if err != nil {
		return err
	}
	if view.Version < current.version {
		return model.Conflict("inventory view moved behind observed version")
	}
	stream, err := o.openWatch(ctx, view.Version)
	if err != nil {
		return err
	}
	defer stream.Close()
	if err := o.Observe(InventoryObservation{Inventory: view, Relist: current.hasList}); err != nil {
		return deliveryError{err}
	}
	current.version, current.hasList = view.Version, true
	cursor := view.Version
	for {
		event, err := stream.Next()
		if err != nil {
			return err
		}
		if event.Version <= cursor {
			return fmt.Errorf("%w: inventory watch cursor moved backwards", model.ErrExpired)
		}
		cursor = event.Version
		if cursor <= current.version || !changesInventory(event.Kind) {
			continue
		}
		list, err := o.list(ctx)
		if err != nil {
			return err
		}
		if list.Version < event.Version {
			return model.Conflict("inventory view moved behind observed version")
		}
		if err := o.Observe(InventoryObservation{Inventory: list, Trigger: &event}); err != nil {
			return deliveryError{err}
		}
		current.version = list.Version
		view = list
	}
}
