package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"podweave/agent"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.SetFlags(log.LstdFlags | log.LUTC)
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return usage()
	}
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:])
	case "agent":
		return serveAgent(ctx, args[1:])
	case "demo":
		return runDemo(ctx, args[1:])
	case "observe":
		return observe(ctx, args[1:])
	case "inspect":
		return inspect(args[1:])
	case "workload":
		if len(args) != 2 {
			return errors.New("usage: podweave workload UID")
		}
		return agent.Work(ctx, os.Stdout, args[1])
	default:
		return usage()
	}
}

func noArgs(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("%s accepts only named flags", flags.Name())
	}
	return nil
}

func usage() error { return errors.New("usage: podweave {serve|agent|demo|observe|inspect} [flags]") }
