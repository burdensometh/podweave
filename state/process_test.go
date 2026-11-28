package state_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"podweave/api"
	"podweave/controller"
	"podweave/model"
	"podweave/state"
)

const crashDirectory = "PODWEAVE_BIND_CUT"

func TestProcessDeathAfterDurableBind(t *testing.T) {
	if directory := os.Getenv(crashDirectory); directory != "" {
		runChildUntilBind(t, directory)
		return
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProcessDeathAfterDurableBind$")
	cmd.Env = append(os.Environ(), crashDirectory+"="+dir)
	cmd.Stderr = os.Stderr
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scan := bufio.NewScanner(pipe)
	var lines []string
	var operation string
	for scan.Scan() {
		line := scan.Text()
		lines = append(lines, line)
		if cut, found := strings.CutPrefix(line, "durable-binding "); found {
			operation = cut
			break
		}
	}
	if operation == "" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatalf("child missed bind boundary: %v", lines)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil {
		t.Fatal("child was not interrupted")
	}
	s, err := state.Open(dir, state.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	world, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	b := world.Bindings["pod"]
	q := world.Queue["pod"]
	entry, err := s.Receipt(operation)
	if err != nil || b.NodeUID != "node" || b.Operation != operation || b.ResourceVersion != entry.Event.Version ||
		q.State != model.Bound || q.ClaimOwner != "" || len(world.Bindings) != 1 {
		t.Fatalf("binding was not atomic: binding=%+v queue=%+v operation=%+v err=%v", b, q, entry, err)
	}
}

func runChildUntilBind(t *testing.T, dir string) {
	cfg := api.DefaultConfig()
	cfg.StateDirectory = dir
	app, err := api.Open(cfg, api.Options{
		Clock: controller.NewManualClock(time.Unix(10000, 0)),
		StateHooks: state.Hooks{AfterSync: func(event model.Event) error {
			if event.Kind == "Bound" {
				fmt.Println("durable-binding " + event.Operation)
				time.Sleep(16 * time.Second)
				return model.ErrUnavailable
			}
			return nil
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	ctx := context.Background()
	if _, err := app.Inventory.ApplyNode(ctx, "create-node", model.NodeRecord{
		UID: "node", Name: "node", Zone: "a", Ready: true, Allocatable: model.Res(model.ResourceCPU, 20, model.ResourceSlots, 1),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := app.Inventory.ApplyPod(ctx, "create-pod", model.PodSpec{
		UID: "pod", Name: "pod", Namespace: "ns", Requests: model.Res(model.ResourceCPU, 1, model.ResourceSlots, 1),
	}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := app.Scheduler.Step(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("parent should have stopped the child")
}
