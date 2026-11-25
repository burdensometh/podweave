package agent

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"podweave/model"
)

const WorkloadReady = "podweave-ready"

type process struct {
	stop   func()
	closed chan struct{}
}

func (p *process) Done() <-chan struct{} { return p.closed }
func (p *process) Stop()                 { p.stop() }

func Processes(executable string, deadline time.Duration, stderr io.Writer) Factory {
	return func(ctx context.Context, b model.Binding) (Workload, error) {
		ctx, cancel := context.WithCancel(ctx)
		cmd := exec.CommandContext(ctx, executable, "workload", b.PodUID)
		cmd.Stderr = stderr
		cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
		reader, err := cmd.StdoutPipe()
		if err != nil {
			cancel()
			return nil, err
		}
		if err = cmd.Start(); err != nil {
			cancel()
			return nil, err
		}
		p := &process{stop: sync.OnceFunc(cancel), closed: make(chan struct{})}
		started := make(chan error, 1)
		go func() {
			defer close(p.closed)
			line, err := bufio.NewReader(io.LimitReader(reader, 256)).ReadString('\n')
			if err == nil && line != WorkloadReady+"\n" {
				err = fmt.Errorf("unexpected workload startup line")
			}
			started <- err
			_ = cmd.Wait()
			cancel()
		}()
		timer := time.NewTimer(deadline)
		defer timer.Stop()
		select {
		case err = <-started:
		case <-ctx.Done():
			err = ctx.Err()
		case <-timer.C:
			err = fmt.Errorf("workload startup timed out")
		}
		if err != nil {
			p.Stop()
			<-p.closed
			return nil, err
		}
		return p, nil
	}
}

func Work(ctx context.Context, out io.Writer, uid string) error {
	if !model.Token(uid) {
		return model.Invalid("workload UID")
	}
	if _, err := fmt.Fprintln(out, WorkloadReady); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func OwnProcesses(stderr io.Writer) (Factory, error) {
	binary, err := os.Executable()
	if err != nil {
		return nil, err
	}
	return Processes(binary, 5*time.Second, stderr), nil
}

func Loop(ctx context.Context, _ model.Binding) (Workload, error) {
	ctx, cancel := context.WithCancel(ctx)
	p := &process{stop: sync.OnceFunc(cancel), closed: make(chan struct{})}
	go func() {
		<-ctx.Done()
		close(p.closed)
	}()
	return p, nil
}
