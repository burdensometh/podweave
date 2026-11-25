package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"podweave/agent"
	"podweave/api"
	"podweave/client"
	"podweave/demo"
	"podweave/state"
)

func serve(ctx context.Context, args []string) (result error) {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	path := fs.String("config", "", "v1 configuration JSON")
	if err := noArgs(fs, args); err != nil {
		return err
	}
	cfg, err := api.Load(*path)
	if err != nil {
		return err
	}
	app, err := api.Open(cfg, api.Options{})
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, app.Close()) }()
	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	log.Printf("PodWeave serving http://%s", listener.Addr())
	return app.Serve(ctx, listener, func(err error) { log.Printf("schedule: %v", err) })
}

func serveAgent(ctx context.Context, args []string) (result error) {
	fs := flag.NewFlagSet("agent", flag.ContinueOnError)
	origin := fs.String("api", "http://127.0.0.1:8090", "loopback API origin")
	node := fs.String("node", "", "node UID represented by this agent")
	interval := fs.Duration("interval", 200*time.Millisecond, "work poll interval")
	if err := noArgs(fs, args); err != nil {
		return err
	}
	if *node == "" || *interval < 10*time.Millisecond || *interval > time.Minute {
		return errors.New("supply -node and a poll interval from 10ms to one minute")
	}
	apiClient, err := client.New(*origin)
	if err != nil {
		return err
	}
	defer apiClient.Close()
	factory, err := agent.OwnProcesses(os.Stderr)
	if err != nil {
		return err
	}
	local, err := agent.New(*node, apiClient, factory)
	if err != nil {
		return err
	}
	defer func() {
		wait, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result = errors.Join(result, local.Close(wait))
	}()
	local.Run(ctx, *interval, func(err error) { log.Printf("agent %s: %v", *node, err) })
	return nil
}

func runDemo(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	out := fs.String("out", "", "fresh directory for v1 demo and snapshots")
	if err := noArgs(fs, args); err != nil {
		return err
	}
	if *out == "" {
		return errors.New("supply -out")
	}
	factory, err := agent.OwnProcesses(os.Stderr)
	if err != nil {
		return err
	}
	return demo.Run(ctx, *out, factory, os.Stdout)
}

func inspect(args []string) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	dir := fs.String("state", "", "offline v1 state directory")
	retention := fs.Int("retention", 512, "recent events for the read view")
	if err := noArgs(fs, args); err != nil {
		return err
	}
	if *dir == "" {
		return errors.New("supply -state")
	}
	info, err := os.Stat(*dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", *dir)
	}
	image, _, err := state.Replay(*dir, *retention)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(state.Summarize(image))
}
