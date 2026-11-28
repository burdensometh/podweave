package client

import (
	"context"
	"errors"
	"fmt"
	"time"

	"podweave/api"
	"podweave/model"
)

type Stream interface {
	Next() (model.Event, error)
	Close() error
}

type InventorySource interface {
	List(context.Context) (api.InventoryView, error)
	OpenWatch(context.Context, uint64) (Stream, error)
}

func (c *Client) List(ctx context.Context) (api.InventoryView, error) {
	return Get[api.InventoryView](ctx, c, "/v1/inventory")
}

func (c *Client) OpenWatch(ctx context.Context, version uint64) (Stream, error) {
	return c.Watch(ctx, version)
}

type InventoryObservation struct {
	Inventory api.InventoryView `json:"inventory"`
	Trigger   *model.Event      `json:"trigger,omitempty"`
	Relist    bool              `json:"relist"`
}

type Observer struct {
	Source  InventorySource
	Retry   time.Duration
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
	case "NodeApplied", "NodeRetired", "PodApplied", "BudgetApplied", "TerminationObserved", "DrainStarted", "HealthObserved":
		return true
	}
	return false
}

func (o Observer) inventory(ctx context.Context, minVersion uint64) (api.InventoryView, error) {
	view, err := o.Source.List(ctx)
	if err != nil {
		return view, err
	}
	if view.APIVersion != model.Version || view.Nodes == nil || view.Pods == nil || view.PDBs == nil {
		return view, model.Invalid("incomplete inventory view")
	}
	if view.Version < minVersion {
		return view, model.Conflict("inventory view moved behind observed version")
	}
	return view, nil
}

func (o Observer) follow(ctx context.Context, current *observerState) error {
	view, err := o.inventory(ctx, current.version)
	if err != nil {
		return err
	}
	stream, err := o.Source.OpenWatch(ctx, view.Version)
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
		if event.Version != cursor+1 {
			return fmt.Errorf("%w: inventory watch gap after %d", model.ErrExpired, cursor)
		}
		cursor = event.Version
		if cursor <= current.version || !changesInventory(event.Kind) {
			continue
		}
		list, err := o.inventory(ctx, event.Version)
		if err != nil {
			return err
		}
		if err := o.Observe(InventoryObservation{Inventory: list, Trigger: &event}); err != nil {
			return deliveryError{err}
		}
		current.version = list.Version
	}
}
