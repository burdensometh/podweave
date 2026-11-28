package demo

import (
	"context"
	"fmt"
	"slices"

	"podweave/api"
	"podweave/binding"
	"podweave/client"
	"podweave/model"
)

type InventoryEvidence struct {
	Inventory  api.InventoryView           `json:"inventory"`
	Queue      api.QueueView               `json:"queue"`
	Budgets    api.List[model.BudgetCheck] `json:"budgets"`
	Capacities []binding.Capacity          `json:"capacities"`
}

func (s *scenario) exportAudit(ctx context.Context, version uint64, receipts []model.EvictionReceipt) error {
	inventory, err := s.client.List(ctx)
	if err != nil {
		return err
	}
	if inventory.Version != version || len(inventory.Nodes) != 6 {
		return fmt.Errorf("inventory does not match final publication")
	}
	queued, err := client.Get[api.QueueView](ctx, s.client, "/v1/queue")
	if err != nil {
		return err
	}
	budgets, err := client.Get[api.List[model.BudgetCheck]](ctx, s.client, "/v1/pdbs")
	if err != nil {
		return err
	}
	if queued.Version != version || budgets.Version != version {
		return fmt.Errorf("queue and budget evidence do not share the same version")
	}
	for _, q := range queued.Items {
		if q.State != model.Bound && q.State != model.Finished {
			return fmt.Errorf("unexpected remaining queue entry: %s in %s", q.PodUID, q.State)
		}
	}
	for _, b := range budgets.Items {
		if b.Held != 0 || b.New != 0 {
			return fmt.Errorf("final evidence shows an active debit: %s", b.UID)
		}
	}
	audit := InventoryEvidence{Inventory: inventory, Queue: queued, Budgets: budgets, Capacities: []binding.Capacity{}}
	for _, uid := range nodes {
		capacity, err := client.Get[binding.Capacity](ctx, s.client, "/v1/capacity/"+uid)
		if err != nil {
			return err
		}
		if capacity.Allocatable != capacity.Used.Add(capacity.Reserved).Add(capacity.Free) {
			return fmt.Errorf("resource conservation failed for %s", uid)
		}
		if capacity.Reserved != (model.Vector{}) {
			return fmt.Errorf("node %s still holds a finished reservation", uid)
		}
		audit.Capacities = append(audit.Capacities, capacity)
	}
	if err := s.write("inventory-evidence.v1.json", audit); err != nil {
		return err
	}
	proofs := make([]binding.ReceiptOutcome, 0, len(receipts))
	for _, r := range receipts {
		proof, err := client.Get[binding.ReceiptOutcome](ctx, s.client, "/v1/evictions/"+r.ID)
		if err != nil {
			return err
		}
		switch r.State {
		case model.EvictionTerminated:
			if err = checkProof(proof, r); err != nil {
				return err
			}
		case model.EvictionCancelled:
			if proof.State != model.EvictionCancelled || proof.Dispatched != nil || proof.CapacityReleased {
				return fmt.Errorf("cancelled eviction %s retained dispatch work", r.ID)
			}
		default:
			return fmt.Errorf("eviction %s never reached a terminal state", r.ID)
		}
		proofs = append(proofs, proof)
	}
	return s.write("eviction-proofs.v1.json", api.List[binding.ReceiptOutcome]{
		APIVersion: model.Version, Version: version, Items: proofs,
	})
}

func checkProof(p binding.ReceiptOutcome, r model.EvictionReceipt) error {
	if p.PodUID != r.PodUID || p.NodeUID != r.NodeUID || p.BindingVersion != r.BindingVersion ||
		p.Accepted.Version != r.AcceptedVersion || p.Dispatched == nil || p.Dispatched.Version != r.DispatchedVersion ||
		p.Finished == nil || p.Finished.Version != r.FinishedVersion || !p.CapacityReleased {
		return fmt.Errorf("eviction %s lacks authoritative event links", r.ID)
	}
	if len(p.Budgets) != len(r.Budgets) {
		return fmt.Errorf("eviction %s lost PDB proof", r.ID)
	}
	for _, b := range r.Budgets {
		index := slices.IndexFunc(p.Budgets, func(row binding.BudgetOutcome) bool { return row.UID == b.UID })
		if index < 0 {
			return fmt.Errorf("eviction %s lost PDB %s", r.ID, b.UID)
		}
		recomputed := b.Ready - b.Held - b.New
		if p.Budgets[index].Projected != recomputed || recomputed < b.MinAvailable {
			return fmt.Errorf("eviction %s has incorrect PDB %s projection", r.ID, b.UID)
		}
	}
	return nil
}
