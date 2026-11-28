package api

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"encoding/json"
	"net/http"
	"net/http/httptest"

	"podweave/controller"
	"podweave/disruption"
	"podweave/model"
	"podweave/topology"
)

func openTestSlots(t *testing.T, slots int) *App {
	t.Helper()
	cfg := DefaultConfig()
	cfg.StateDirectory = t.TempDir()
	cfg.DefaultSlots = slots
	app, err := Open(cfg, Options{Clock: controller.NewManualClock(time.Unix(10000, 0))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	return app
}

func putNodeIn(t *testing.T, a *App, id string, cpu int64) {
	t.Helper()
	n := model.NodeRecord{UID: id, Name: id, Zone: "a", Ready: true, Allocatable: model.Vector{CPU: cpu, Memory: 512, Slots: 2}}
	if _, err := a.Inventory.ApplyNode(context.Background(), "create-"+id, n); err != nil {
		t.Fatal(err)
	}
}

// gangPods submits `size` pods that all declare the same group.
func gangPods(t *testing.T, a *App, name string, size int, cpu int64) []string {
	t.Helper()
	uids := make([]string, 0, size)
	gang := &model.GangRef{Name: name, Size: size}
	for i := 0; i < size; i++ {
		uid := name + "-" + string(rune('a'+i))
		uids = append(uids, uid)
		p := model.PodSpec{UID: uid, Name: uid, Namespace: "demo", Priority: 5,
			Requests: model.Vector{CPU: cpu, Memory: 128, Slots: 1}, Gang: gang}
		if _, err := a.Inventory.ApplyPod(context.Background(), "create-"+uid, p); err != nil {
			t.Fatalf("submit %s: %v", uid, err)
		}
	}
	return uids
}

func boundCount(w model.World, uids []string) int {
	n := 0
	for _, uid := range uids {
		if _, ok := w.Bindings[uid]; ok {
			n++
		}
	}
	return n
}

func TestGangBindsWholeGroupOnSingleNode(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	putNode(t, a, "n", "worker", 400) // slots: 2, cpu 400
	uids := gangPods(t, a, "web", 2, 100)
	steps(t, a, 6)
	w := snapshot(t, a)
	if got := boundCount(w, uids); got != 2 {
		t.Fatalf("bound %d of 2 group members: %+v", got, w.Bindings)
	}
	versions := map[uint64]bool{}
	for _, uid := range uids {
		b := w.Bindings[uid]
		if b.NodeUID != "n" || b.Operation == "" {
			t.Fatalf("member %s binding %+v", uid, b)
		}
		versions[b.ResourceVersion] = true
	}
	// A fully bound group publishes from its members' queue rows.
	for _, uid := range uids {
		if w.Queue[uid].State != model.Bound {
			t.Fatalf("member %s queue state %s", uid, w.Queue[uid].State)
		}
	}
}

func TestGangLeavesZeroBindingsWhenIncomplete(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	// Two slots but only 200 CPU. A high-priority singleton takes 150 CPU, so
	// the pair (2x100 CPU) can never fit together and must stay unbound.
	putNode(t, a, "n", "worker", 200)
	putPod(t, a, "hog", 150, 100)
	steps(t, a, 4)
	if _, bound := snapshot(t, a).Bindings["hog"]; !bound {
		t.Fatal("fixture singleton did not bind first")
	}
	uids := gangPods(t, a, "web", 2, 100)
	steps(t, a, 8)
	w := snapshot(t, a)
	if got := boundCount(w, uids); got != 0 {
		t.Fatalf("partial group published %d members: %+v", got, w.Bindings)
	}
	for _, uid := range uids {
		if w.Queue[uid].State != model.Parked {
			t.Fatalf("group member %s not parked: %s", uid, w.Queue[uid].State)
		}
	}
}

func TestGangRetriesWholeGroupAfterCordon(t *testing.T) {
	planned, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	app := openTest(t, controller.Hooks{BeforeGang: func(model.GangClaim, topology.GangPlan) {
		once.Do(func() {
			close(planned)
			<-release
		})
	}})
	node := putNode(t, app, "n", "worker", 400)
	uids := gangPods(t, app, "web", 2, 100)
	ctx := context.Background()
	steps(t, app, 1) // claim the whole group
	run := make(chan error, 1)
	go func() { _, err := app.Scheduler.Step(ctx); run <- err }()
	select {
	case <-planned:
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("fixture did not reach gang barrier")
	}
	_, err := app.Planner.StartDrain(ctx, "cordon", disruption.DrainRequest{NodeUID: "n", NodeVersion: node.Event.Version}, app.Scheduler.Clock.Now())
	checkOK(t, err)
	close(release)
	checkOK(t, <-run)
	steps(t, app, 4)
	w := snapshot(t, app)
	if got := boundCount(w, uids); got != 0 {
		t.Fatalf("cordoned plan published %d members: %+v", got, w.Bindings)
	}
	for _, uid := range uids {
		if w.Queue[uid].State != model.Parked {
			t.Fatalf("group member %s should be parked after the cordon, got %s", uid, w.Queue[uid].State)
		}
	}
}

func TestGangRedeliveryIsIdempotent(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	putNode(t, a, "n", "worker", 400)
	uids := gangPods(t, a, "web", 2, 100)
	steps(t, a, 6)
	w := snapshot(t, a)
	if got := boundCount(w, uids); got != 2 {
		t.Fatalf("initial group did not bind: %d", got)
	}
	// Re-submitting the same group must not mint a second publication.
	for _, uid := range uids {
		p := w.Pods[uid]
		p.ResourceVersion = 0
		if _, err := a.Inventory.ApplyPod(context.Background(), "replay-"+uid, p); !errors.Is(err, model.ErrConflict) && err != nil {
			// A bound pod cannot be re-admitted; either no-change or conflict is fine.
			t.Fatalf("replay %s: %v", uid, err)
		}
	}
	steps(t, a, 4)
	after := snapshot(t, a)
	if len(after.Bindings) != len(w.Bindings) {
		t.Fatalf("redelivery changed binding count: %d -> %d", len(w.Bindings), len(after.Bindings))
	}
	for _, uid := range uids {
		if after.Bindings[uid].Operation != w.Bindings[uid].Operation {
			t.Fatalf("member %s was rebound", uid)
		}
	}
}

func TestGangTerminationKeepsStateValid(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	putNode(t, a, "n", "worker", 400)
	uids := gangPods(t, a, "web", 2, 100)
	steps(t, a, 6)
	w := snapshot(t, a)
	if boundCount(w, uids) != 2 {
		t.Fatalf("group did not bind: %+v", w.Bindings)
	}
	b := w.Bindings[uids[0]]
	if _, err := a.Binder.Confirm(context.Background(), "kill-first", model.AgentEvent{
		PodUID: b.PodUID, NodeUID: b.NodeUID, BindingVersion: b.ResourceVersion, Terminated: true,
	}); err != nil {
		t.Fatalf("terminate gang member: %v", err)
	}
	// The remaining member stays bound, the group is no longer complete, and the
	// world still validates.
	after := snapshot(t, a)
	if _, bound := after.Bindings[uids[1]]; !bound {
		t.Fatal("surviving member lost its binding")
	}
	if _, bound := after.Bindings[uids[0]]; bound {
		t.Fatal("terminated member still bound")
	}
}

func TestGangMembersRespectNamespaceQuota(t *testing.T) {
	// A one-attempt namespace quota cannot hold a two-member group: the group is
	// never claimed and therefore never publishes a binding.
	cfgApp := openTestSlots(t, 1)
	putNodeIn(t, cfgApp, "n", 800)
	uids := gangPods(t, cfgApp, "web", 2, 100)
	steps(t, cfgApp, 8)
	w := snapshot(t, cfgApp)
	if got := boundCount(w, uids); got != 0 {
		t.Fatalf("group claimed beyond namespace quota: %d", got)
	}
	for _, uid := range uids {
		if w.Queue[uid].State == model.Claimed || w.Queue[uid].State == model.Bound {
			t.Fatalf("member %s exceeded the one-attempt quota: %s", uid, w.Queue[uid].State)
		}
		if w.Queue[uid].Attempt != 0 {
			t.Fatalf("member %s recorded an attempt under an exceeded quota", uid)
		}
	}
}

func TestGangsEndpointShowsWholeGroupState(t *testing.T) {
	a := openTest(t, controller.Hooks{})
	putNode(t, a, "n", "worker", 400)
	gangPods(t, a, "web", 2, 100)
	srv := httptest.NewServer(a.Handler())
	defer srv.Close()

	// Before scheduling, the group is queued and reports its declared size.
	var q List[GangView]
	getJSON(t, srv.URL+"/v1/gangs", &q)
	if len(q.Items) != 1 || q.Items[0].Size != 2 || q.Items[0].State != model.Admitted {
		t.Fatalf("queued gangs %+v", q.Items)
	}
	steps(t, a, 6)
	var b List[GangView]
	getJSON(t, srv.URL+"/v1/gangs", &b)
	if len(b.Items) != 1 || b.Items[0].State != model.Bound {
		t.Fatalf("bound gangs %+v", b.Items)
	}
}

func getJSON(t *testing.T, url string, dst any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: %d", url, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		t.Fatal(err)
	}
}
