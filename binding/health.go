package binding

import (
	"context"
	"time"

	"podweave/model"
	"podweave/queue"
	"podweave/state"
)

// ObserveHealth records an agent heartbeat for a leased node. Existing residents
// keep occupying capacity; recovery reuses the stored lease expiry deadline and
// leaves cordon/drain state untouched.
func (b Binder) ObserveHealth(ctx context.Context, op string, health model.NodeHealth, now time.Time) (state.Result, error) {
	if !model.Token(health.NodeUID) {
		return state.Result{}, model.Invalid("node health identity")
	}
	now = now.UTC()
	return b.Store.Commit(ctx, state.Command{ID: op, Kind: "HealthObserved", Subject: health.NodeUID, Value: health},
		func(w *model.World, event *model.Event) error {
			node, found := w.Nodes[health.NodeUID]
			if !found {
				return model.ErrNotFound
			}
			if node.Retired {
				return model.Conflict("retired node UID cannot renew health")
			}
			if !node.HealthLeaseEnabled() {
				return model.Conflict("node has no health lease configured")
			}
			wasExpired := node.HealthLeaseExpired(now)
			node.LastHealthAt = now
			node.ResourceVersion = w.Version
			w.Nodes[node.UID] = node
			// A recovered node is eligible again; re-evaluate parked pods against
			// its current identity and any pre-existing cordon/drain state.
			if wasExpired && node.CordonVersion == 0 {
				queue.Wake(w, &node, "", "HealthLeaseRecovered", now)
			}
			if wasExpired {
				event.Reason = "HealthLeaseRecovered"
			} else {
				event.Reason = "HealthLeaseRenewed"
			}
			return nil
		})
}
