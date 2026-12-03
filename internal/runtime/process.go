package runtime

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"

	"github.com/goforgames/gopherserver/internal/contract"
)

// adoptedPoll is how often the runtime checks whether a game process it
// adopted from another core is still running.
const adoptedPoll = 100 * time.Millisecond

// process is a game process the runtime runs: one it started, or one a
// core that handed over to it had started.
type process struct {
	p      *os.Process
	exited chan struct{} // closed once the process has exited
	err    error         // why it exited, when known; set before exited is closed
}

// startProcess starts spec's command with the game's name and the game and
// store socket paths in its environment. Its output goes to the core's.
func startProcess(spec Spec, storeSocket string) (*process, error) {
	cmd := exec.CommandContext(context.Background(), spec.Command, spec.Args...) // stopped by stop, by signal
	cmd.Env = append(os.Environ(), spec.Env...)
	cmd.Env = append(cmd.Env, contract.EnvGameSocket+"="+spec.Socket, contract.EnvGameName+"="+spec.Name)
	if storeSocket != "" {
		cmd.Env = append(cmd.Env, contract.EnvStoreSocket+"="+storeSocket)
	}
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("runtime: starting %s: %w", spec.Command, err)
	}
	p := &process{p: cmd.Process, exited: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.exited)
	}()
	return p, nil
}

// adoptProcess takes over game process pid, which a core that handed over
// had started. It is not this process's child, so its exit is noticed by
// polling.
func adoptProcess(pid int) (*process, error) {
	op, err := os.FindProcess(pid)
	if err == nil {
		err = op.Signal(syscall.Signal(0))
	}
	if err != nil {
		return nil, fmt.Errorf("runtime: game process %d: %w", pid, err)
	}
	p := &process{p: op, exited: make(chan struct{})}
	go func() {
		t := time.NewTicker(adoptedPoll)
		defer t.Stop()
		for range t.C {
			if op.Signal(syscall.Signal(0)) != nil {
				close(p.exited)
				return
			}
		}
	}()
	return p, nil
}

// pid returns the process ID.
func (p *process) pid() int { return p.p.Pid }

// stop asks the process to stop with SIGTERM, kills it once timeout has
// passed, and returns after it has exited.
func (p *process) stop(timeout time.Duration) {
	select {
	case <-p.exited:
		return
	default:
	}
	_ = p.p.Signal(syscall.SIGTERM)
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-p.exited:
	case <-t.C:
		_ = p.p.Kill()
		<-p.exited
	}
}
