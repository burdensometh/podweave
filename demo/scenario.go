package demo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"podweave/agent"
	"podweave/api"
	"podweave/client"
	"podweave/controller"
	"podweave/model"
	"podweave/state"
)

type Observation struct {
	Flow    string `json:"flow"`
	Details any    `json:"details"`
}

type Report struct {
	APIVersion   string        `json:"apiVersion"`
	Observations []Observation `json:"observations"`
}

type scenario struct {
	cfg     api.Config
	clock   *controller.ManualClock
	api     atomic.Pointer[api.App]
	handler atomic.Value
	http    *httptest.Server
	client  *client.Client
	agents  []*agent.Agent
	out     string
	report  Report
}

func Run(ctx context.Context, out string, factory agent.Factory, stdout io.Writer) (result error) {
	if out == "" || factory == nil {
		return model.Invalid("demo output directory or workload factory")
	}
	if err := os.Mkdir(out, 0o750); err != nil {
		return err
	}
	s := &scenario{
		cfg: api.DefaultConfig(), clock: controller.NewManualClock(time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)),
		out: out, report: Report{APIVersion: model.Version, Observations: []Observation{}},
	}
	s.cfg.StateDirectory = filepath.Join(out, "state")
	s.cfg.EventRetention = 512
	if err := s.open(); err != nil {
		return err
	}
	defer func() { result = errors.Join(result, s.close()) }()
	s.http = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { s.handler.Load().(http.Handler).ServeHTTP(w, r) }))
	var err error
	s.client, err = client.New(s.http.URL)
	if err != nil {
		return err
	}
	if err = s.populate(ctx, factory); err != nil {
		return err
	}
	if err = s.preempt(ctx); err != nil {
		return err
	}
	if err = s.drain(ctx); err != nil {
		return err
	}
	if err = s.abortAndRedrain(ctx); err != nil {
		return err
	}
	if err = s.exportFinal(ctx); err != nil {
		return err
	}
	if err = s.write("report.v1.json", s.report); err != nil {
		return err
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(s.report)
}

func (s *scenario) open() error {
	app, err := api.Open(s.cfg, api.Options{Clock: s.clock})
	if err != nil {
		return err
	}
	s.api.Store(app)
	s.handler.Store(app.Handler())
	return nil
}

func (s *scenario) restart() error {
	if err := s.api.Load().Close(); err != nil {
		return err
	}
	return s.open()
}

func (s *scenario) close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var err error
	for _, a := range s.agents {
		err = errors.Join(err, a.Close(ctx))
	}
	if s.client != nil {
		s.client.Close()
	}
	if s.http != nil {
		s.http.Close()
	}
	return errors.Join(err, s.api.Load().Close())
}

func (s *scenario) write(name string, value any) error {
	f, err := os.OpenFile(filepath.Join(s.out, name), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o640)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return errors.Join(enc.Encode(value), f.Close())
}

func (s *scenario) snapshot() (model.World, error) { return s.api.Load().Store.Snapshot() }

func (s *scenario) note(flow string, details any) {
	s.report.Observations = append(s.report.Observations, Observation{Flow: flow, Details: details})
}

func (s *scenario) pump(ctx context.Context, label string, schedule, agents bool, done func(model.World) bool) (model.World, error) {
	for pass := 0; pass < 200; pass++ {
		if err := ctx.Err(); err != nil {
			return model.World{}, err
		}
		before, err := s.snapshot()
		if err != nil {
			return model.World{}, err
		}
		if done(before) {
			return before, nil
		}
		if schedule {
			if _, err := s.api.Load().Scheduler.Step(ctx); err != nil {
				return model.World{}, fmt.Errorf("%s: %w", label, err)
			}
		}
		after, err := s.snapshot()
		if err != nil {
			return model.World{}, err
		}
		if done(after) {
			return after, nil
		}
		if agents {
			for _, a := range s.agents {
				if err := a.Step(ctx); err != nil {
					return model.World{}, fmt.Errorf("%s worker: %w", label, err)
				}
			}
		}
		if before.Version == after.Version {
			timer := time.NewTimer(5 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return model.World{}, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return model.World{}, fmt.Errorf("%s did not converge", label)
}

func saveFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Close())
}

func (s *scenario) capture(ctx context.Context, name string, checkpoint bool) error {
	if checkpoint {
		if err := s.client.Checkpoint(ctx); err != nil {
			return err
		}
	}
	target := filepath.Join(s.out, "snapshots", name)
	if err := os.MkdirAll(target, 0o750); err != nil {
		return err
	}
	for _, file := range []string{"checkpoint.v1.json", "transactions.v1.ndjson"} {
		if err := saveFile(filepath.Join(s.cfg.StateDirectory, file), filepath.Join(target, file)); err != nil {
			return err
		}
	}
	image, _, err := state.Replay(target, s.cfg.EventRetention)
	if err != nil {
		return err
	}
	world, err := s.snapshot()
	if err != nil {
		return err
	}
	if image.World.Version != world.Version {
		return fmt.Errorf("captured version differs from live version")
	}
	return nil
}
