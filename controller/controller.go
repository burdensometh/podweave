package controller

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"podweave/binding"
	"podweave/disruption"
	"podweave/model"
	"podweave/queue"
	"podweave/state"
	"podweave/topology"
)

type Clock interface{ Now() time.Time }

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now().UTC() }

type Hooks struct {
	BeforePlacement func(model.Claim, topology.Plan)
}

type Controller struct {
	Store    *state.Store
	Queue    queue.Queue
	Binder   binding.Binder
	Planner  disruption.Planner
	Clock    Clock
	Owner    string
	Hooks    Hooks
	Topology *topology.Cache
}

func Operation(kind string, values ...any) string {
	digest, err := state.Digest(values)
	if err != nil {
		panic(err)
	}
	return kind + "-" + digest
}

func ignorable(err error) bool {
	return errors.Is(err, model.ErrNoChange) || errors.Is(err, model.ErrConflict) || errors.Is(err, model.ErrExpired)
}

func (c Controller) Step(ctx context.Context) (bool, error) {
	w, err := c.Store.Snapshot()
	if err != nil {
		return false, err
	}
	now := c.Clock.Now().UTC()
	if c.Topology != nil {
		// One sync serves every nomination and placement decision in this step.
		_ = c.Topology.Sync(c.Store)
	}
	for _, n := range nominations(w) {
		ok, reason := c.canCommit(w, n)
		var err error
		switch {
		case ok:
			_, err = c.Binder.CommitNominated(ctx, Operation("consume", n.ID, w.Version), n.PodUID, n.ID, w.Version)
		case reason == "VictimsPending":
			continue
		default:
			_, err = c.Planner.Cancel(ctx, Operation("cancel", n.ID, w.Version), n.PodUID, n.ID, reason, now)
		}
		if err != nil && ignorable(err) {
			return false, nil
		}
		return err == nil, err
	}
	for _, d := range drains(w) {
		_, err := c.Planner.AdvanceDrain(ctx, Operation("drain", d.NodeUID, w.Version), d.NodeUID, w.Version)
		if err == nil {
			return true, nil
		}
		if !ignorable(err) {
			return false, err
		}
	}
	for _, entry := range queue.Ordered(w) {
		if entry.State == model.Claimed && entry.ClaimOwner == c.Owner && now.Before(entry.ExpiresAt) {
			return c.schedule(ctx, w, entry.Claim())
		}
	}
	_, result, err := c.Queue.ClaimNext(ctx, Operation("claim", c.Owner, w.Version), c.Owner, now)
	if err != nil && ignorable(err) {
		return false, nil
	}
	return result.Event.Version > 0, err
}

func (c Controller) plan(w model.World, pod model.PodSpec) topology.Plan {
	if c.Topology == nil {
		return topology.Rank(w, pod)
	}
	if err := c.Topology.Sync(c.Store); err != nil {
		return topology.Rank(w, pod)
	}
	return c.Topology.Plan(w, pod)
}

func (c Controller) canCommit(w model.World, n model.Nomination) (bool, string) {
	if c.Topology == nil {
		return binding.CanCommit(w, n)
	}
	if err := c.Topology.Sync(c.Store); err != nil {
		return binding.CanCommit(w, n)
	}
	pod := w.Pods[n.PodUID]
	return binding.CanCommitView(w, n, func(uid string) topology.Candidate {
		candidate, ok := c.Topology.Candidate(w, pod, uid)
		if !ok {
			return topology.Domains(w, pod).Assess(uid, pod.UID)
		}
		return candidate
	})
}

func (c Controller) schedule(ctx context.Context, w model.World, claim model.Claim) (bool, error) {
	pod := w.Pods[claim.PodUID]
	plan := c.plan(w, pod)
	if c.Hooks.BeforePlacement != nil {
		c.Hooks.BeforePlacement(claim, plan)
	}
	var err error
	if plan.Selected != nil {
		_, err = c.Binder.TryBind(ctx, Operation("bind", claim, w.Version), claim, plan, c.Clock.Now())
	} else {
		alternative := disruption.Plan(w, pod)
		if alternative.Selected != nil {
			_, err = c.Planner.Nominate(ctx, Operation("reserve", claim, w.Version), claim, alternative, c.Clock.Now())
		} else {
			reason := alternative.Reason
			if len(plan.Domains) == 0 {
				reason = "NoEligibleDomain"
			}
			_, err = c.Queue.Park(ctx, Operation("park", claim, w.Version), claim, reason, c.Clock.Now(), &w.Version)
		}
	}
	if err != nil && ignorable(err) {
		return false, nil
	}
	return err == nil, err
}

func nominations(w model.World) []model.Nomination {
	var active []model.Nomination
	for _, n := range w.Nominations {
		if n.State == model.NominationActive {
			active = append(active, n)
		}
	}
	slices.SortFunc(active, func(a, b model.Nomination) int {
		if n := cmp.Compare(w.Pods[b.PodUID].Priority, w.Pods[a.PodUID].Priority); n != 0 {
			return n
		}
		return cmp.Compare(a.PodUID, b.PodUID)
	})
	return active
}

func drains(w model.World) []model.Drain {
	var active []model.Drain
	for _, d := range w.Drains {
		if d.Phase != model.DrainCompleted {
			active = append(active, d)
		}
	}
	slices.SortFunc(active, func(a, b model.Drain) int { return cmp.Compare(a.CordonVersion, b.CordonVersion) })
	return active
}

func (c Controller) Run(ctx context.Context, interval time.Duration, report func(error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		for i := 0; i < 64 && ctx.Err() == nil; i++ {
			moved, err := c.Step(ctx)
			if err != nil && report != nil && ctx.Err() == nil {
				report(err)
			}
			if !moved {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
