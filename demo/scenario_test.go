package demo

import (
	"context"
	"io"
	"path/filepath"
	"testing"
	"time"

	"podweave/agent"
	"podweave/model"
	"podweave/state"
)

func TestDemoProducesPortableV1StateAtFourCuts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	out := filepath.Join(t.TempDir(), "run")
	if err := Run(ctx, out, agent.Loop, io.Discard); err != nil {
		t.Fatal(err)
	}
	cuts := map[string]func(model.World) bool{
		"parked": func(w model.World) bool { return w.Queue["high"].State == model.Parked && len(w.Evictions) == 0 },
		"active-nomination": func(w model.World) bool {
			return w.Nominations["high"].State == model.NominationActive && len(w.Bindings) == 6
		},
		"partial-drain": func(w model.World) bool {
			return w.Drains["b-1"].Phase == model.DrainWaiting && w.Used("b-1", nil).Slots == 1
		},
		"aborted-drain": func(w model.World) bool {
			return w.Drains["b-1"].Phase == model.DrainAborted && w.Nodes["b-1"].CordonVersion == 0 &&
				w.Bindings["reflow"].NodeUID == "b-1" && w.Used("b-1", nil).Slots == 1
		},
		"final": func(w model.World) bool {
			return w.Drains["b-1"].Phase == model.DrainCompleted && len(w.Evictions) == 6 &&
				len(w.DrainHistory["b-1"]) == 2 && w.Drains["b-1"].Generation == 3
		},
	}
	for name, check := range cuts {
		image, _, err := state.Replay(filepath.Join(out, "snapshots", name), 512)
		if err != nil || !check(image.World) {
			t.Fatalf("%s failed replay: %v", name, err)
		}
	}
}
