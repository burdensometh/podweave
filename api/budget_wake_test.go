package api

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"podweave/controller"
	"podweave/model"
)

func openBudgetTest(t *testing.T) (*App, *controller.ManualClock) {
	t.Helper()
	cfg := DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	clock := controller.NewManualClock(time.Unix(20000, 0))
	app, err := Open(cfg, Options{Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	return app, clock
}

func budgetNode(t *testing.T, a *App, id string, cpu, slots int64) {
	t.Helper()
	n := model.NodeRecord{UID: id, Name: id, Zone: "a", Ready: true, Allocatable: model.Vector{CPU: cpu, Memory: 512, Slots: slots}}
	_, err := a.Inventory.ApplyNode(context.Background(), "node-"+id, n)
	checkOK(t, err)
}

func budgetPod(t *testing.T, a *App, id string, cpu int64, priority int, app string) {
	t.Helper()
	p := model.PodSpec{UID: id, Name: id, Namespace: "demo", Priority: priority,
		Requests: model.Vector{CPU: cpu, Memory: 128, Slots: 1}, Labels: model.Selector{"app": app}}
	_, err := a.Inventory.ApplyPod(context.Background(), "pod-"+id, p)
	checkOK(t, err)
}

func budget(t *testing.T, a *App, id string, version uint64, app string, floor int) uint64 {
	t.Helper()
	operation := fmt.Sprintf("budget-%s-%d-%d", id, version, floor)
	result, err := a.Inventory.ApplyPDB(context.Background(), operation, model.PDB{
		UID: id, Name: id, Namespace: "demo", ResourceVersion: version,
		Selector: model.Selector{"app": app}, MinAvailable: floor,
	})
	checkOK(t, err)
	return result.Event.Version
}

func confirmReady(t *testing.T, a *App, podUID string) {
	t.Helper()
	binding, found := snapshot(t, a).Bindings[podUID]
	if !found {
		t.Fatalf("pod %s has no binding to confirm", podUID)
	}
	report := model.AgentEvent{PodUID: podUID, NodeUID: binding.NodeUID, BindingVersion: binding.ResourceVersion, Ready: true}
	_, err := a.Binder.Confirm(context.Background(), "ready-"+podUID, report)
	checkOK(t, err)
}

// parkHigh submits a pod that cannot place directly and is refused by the
// budget, returning its parked queue entry.
func parkHigh(t *testing.T, a *App, id string, cpu int64, priority int) model.QueueEntry {
	t.Helper()
	budgetPod(t, a, id, cpu, priority, "critical")
	steps(t, a, 2)
	entry := snapshot(t, a).Queue[id]
	if entry.State != model.Parked || entry.Reason != "BudgetBlocked" || len(entry.BlockedBudgets) == 0 {
		t.Fatalf("pod %s not parked on a budget: %+v", id, entry)
	}
	return entry
}

func TestBudgetRelaxWakesParkedPodEarly(t *testing.T) {
	app, clock := openBudgetTest(t)
	budgetNode(t, app, "n", 100, 2)
	budgetPod(t, app, "low", 100, 0, "low")
	steps(t, app, 2)
	confirmReady(t, app, "low")
	version := budget(t, app, "main", 0, "low", 1)
	parked := parkHigh(t, app, "high", 100, 10)
	if !clock.Now().Before(parked.NotBefore) {
		t.Fatalf("fixture did not park before the retry time: %+v", parked)
	}
	budget(t, app, "main", version, "low", 0)
	woken := snapshot(t, app).Queue["high"]
	if woken.State != model.Admitted || woken.Reason != "BudgetChanged" {
		t.Fatalf("budget availability did not wake the pod: %+v", woken)
	}
	if woken.SubmitSequence != parked.SubmitSequence || woken.Attempt != parked.Attempt || woken.Failures != parked.Failures {
		t.Fatalf("early wake moved the queue cursor: %+v -> %+v", parked, woken)
	}
	steps(t, app, 2)
	w := snapshot(t, app)
	if w.Nominations["high"].State != model.NominationActive || len(w.Evictions) != 1 {
		t.Fatalf("woken pod did not reserve preemption: %+v", w.Nominations["high"])
	}
}

func TestUnrelatedBudgetChangeKeepsPodParked(t *testing.T) {
	app, _ := openBudgetTest(t)
	budgetNode(t, app, "n", 100, 2)
	budgetPod(t, app, "low", 100, 0, "low")
	steps(t, app, 2)
	confirmReady(t, app, "low")
	version := budget(t, app, "main", 0, "low", 1)
	parked := parkHigh(t, app, "high", 100, 10)
	other := budget(t, app, "other", 0, "other", 0)
	budget(t, app, "other", other, "other", 3)
	budget(t, app, "main", version, "low", 2)
	entry := snapshot(t, app).Queue["high"]
	if entry.State != model.Parked || !entry.NotBefore.Equal(parked.NotBefore) || entry.Attempt != parked.Attempt {
		t.Fatalf("unrelated budget change dequeued the pod: %+v", entry)
	}
	if !slices.Equal(entry.BlockedBudgets, parked.BlockedBudgets) {
		t.Fatalf("blocking budgets changed while still blocked: %+v", entry)
	}
}

func TestBlockingBudgetRecordTracksTheCurrentBlocker(t *testing.T) {
	app, _ := openBudgetTest(t)
	budgetNode(t, app, "n", 100, 2)
	budgetPod(t, app, "low", 100, 0, "low")
	steps(t, app, 2)
	confirmReady(t, app, "low")
	main := budget(t, app, "main", 0, "low", 1)
	parked := parkHigh(t, app, "high", 100, 10)
	if !slices.Equal(parked.BlockedBudgets, []string{"main"}) {
		t.Fatalf("parked pod did not record its blocking budget: %+v", parked)
	}
	side := budget(t, app, "side", 0, "low", 2)
	budget(t, app, "main", main, "low", 0)
	entry := snapshot(t, app).Queue["high"]
	if entry.State != model.Parked || !slices.Equal(entry.BlockedBudgets, []string{"side"}) {
		t.Fatalf("blockage record did not follow the current blocker: %+v", entry)
	}
	budget(t, app, "side", side, "low", 0)
	if woken := snapshot(t, app).Queue["high"]; woken.State != model.Admitted {
		t.Fatalf("relaxing the recorded blocker did not wake the pod: %+v", woken)
	}
}

func TestReadyAndBudgetUpdateShareOneAttempt(t *testing.T) {
	app, _ := openBudgetTest(t)
	budgetNode(t, app, "n", 250, 5)
	budgetPod(t, app, "low-1", 100, 0, "low")
	budgetPod(t, app, "low-2", 100, 0, "low")
	steps(t, app, 4)
	confirmReady(t, app, "low-1")
	confirmReady(t, app, "low-2")
	version := budget(t, app, "main", 0, "low", 2)
	budget(t, app, "side", 0, "other", 0)
	parked := parkHigh(t, app, "high", 100, 10)
	budgetPod(t, app, "other", 25, 0, "other")
	steps(t, app, 2)
	confirmReady(t, app, "other")
	if entry := snapshot(t, app).Queue["high"]; entry.State != model.Parked || !entry.NotBefore.Equal(parked.NotBefore) {
		t.Fatalf("readiness outside the blocking budgets woke the pod: %+v", entry)
	}
	budgetPod(t, app, "low-3", 25, 0, "low")
	steps(t, app, 2)
	confirmReady(t, app, "low-3")
	woken := snapshot(t, app).Queue["high"]
	if woken.State != model.Admitted || woken.Reason != "ReadinessChanged" {
		t.Fatalf("ready confirmation did not wake the pod: %+v", woken)
	}
	budget(t, app, "main", version, "low", 1)
	if entry := snapshot(t, app).Queue["high"]; entry.State != model.Admitted || entry.Attempt != parked.Attempt {
		t.Fatalf("second report of the same mitigation produced another wake: %+v", entry)
	}
	steps(t, app, 2)
	w := snapshot(t, app)
	entry := w.Queue["high"]
	if entry.Attempt != parked.Attempt+1 || entry.State != model.Nominated || w.Nominations["high"].State != model.NominationActive {
		t.Fatalf("shared mitigation did not yield exactly one attempt: %+v", entry)
	}
}

func TestEarlyWakeKeepsSubmitOrder(t *testing.T) {
	app, _ := openBudgetTest(t)
	budgetNode(t, app, "n", 100, 2)
	budgetPod(t, app, "low", 100, 0, "low")
	steps(t, app, 2)
	confirmReady(t, app, "low")
	version := budget(t, app, "main", 0, "low", 1)
	first := parkHigh(t, app, "high-a", 100, 10)
	second := parkHigh(t, app, "high-b", 100, 10)
	budget(t, app, "main", version, "low", 0)
	w := snapshot(t, app)
	if w.Queue["high-a"].State != model.Admitted || w.Queue["high-b"].State != model.Admitted {
		t.Fatalf("budget availability did not wake both pods: %+v", w.Queue)
	}
	if w.Queue["high-a"].SubmitSequence != first.SubmitSequence || w.Queue["high-b"].SubmitSequence != second.SubmitSequence {
		t.Fatalf("early wake rewrote submit order: %+v", w.Queue)
	}
	claimed, _, err := app.Queue.ClaimNext(context.Background(), "claim-after-wake", "leader", app.Scheduler.Clock.Now())
	checkOK(t, err)
	if claimed.PodUID != "high-a" || claimed.Attempt != first.Attempt+1 {
		t.Fatalf("early wake changed peer wait order: %+v", claimed)
	}
}
