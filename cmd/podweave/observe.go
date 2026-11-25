package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"podweave/client"
)

func observe(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("observe", flag.ContinueOnError)
	origin := fs.String("api", "http://127.0.0.1:8090", "numeric loopback HTTP API")
	retry := fs.Duration("retry", 250*time.Millisecond, "reconnect interval")
	if err := noArgs(fs, args); err != nil {
		return err
	}
	c, err := client.New(*origin)
	if err != nil {
		return err
	}
	defer c.Close()
	encoder := json.NewEncoder(os.Stdout)
	watcher := client.Observer{
		Source: c, Retry: *retry,
		Observe: func(observation client.InventoryObservation) error { return encoder.Encode(observation) },
		Warn:    func(err error) { log.Printf("inventory observation interrupted: %v", err) },
	}
	return watcher.Run(ctx)
}
