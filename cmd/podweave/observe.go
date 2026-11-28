package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"strings"
	"time"

	"podweave/client"
	"podweave/state"
)

func observe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("observe", flag.ContinueOnError)
	origin := fs.String("api", "http://127.0.0.1:8090", "numeric loopback HTTP API")
	retry := fs.Duration("retry", 250*time.Millisecond, "reconnect interval")
	namespace := fs.String("namespace", "", "limit the observation to one namespace")
	kinds := fs.String("kinds", "", "comma separated resource categories: nodes, pods, pdbs")
	if err := noArgs(fs, args); err != nil {
		return err
	}
	c, err := client.New(*origin)
	if err != nil {
		return err
	}
	defer c.Close()
	var selected []string
	if *kinds != "" {
		for _, kind := range strings.Split(*kinds, ",") {
			if kind = strings.TrimSpace(kind); kind != "" {
				selected = append(selected, kind)
			}
		}
	}
	filter, err := state.ParseFilter(*namespace, selected)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	watcher := client.Observer{
		Source: c, Retry: *retry, Filter: filter,
		Observe: func(observation client.InventoryObservation) error { return encoder.Encode(observation) },
		Warn:    func(err error) { log.Printf("inventory observation interrupted: %v", err) },
	}
	return watcher.Run(ctx)
}
