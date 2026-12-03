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

// process is a game process the runtime started.
type process struct {
	cmd    *exec.Cmd
	exited chan struct{} // closed once the process has exited and been reaped
	err    error         // Wait's result, set before exited is closed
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
	p := &process{cmd: cmd, exited: make(chan struct{})}
	go func() {
		p.err = cmd.Wait()
		close(p.exited)
	}()
	return p, nil
}

// pid returns the process ID.
func (p *process) pid() int { return p.cmd.Process.Pid }

// stop asks the process to stop with SIGTERM, kills it once timeout has
// passed, and returns after it has exited.
func (p *process) stop(timeout time.Duration) {
	select {
	case <-p.exited:
		return
	default:
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-p.exited:
	case <-t.C:
		_ = p.cmd.Process.Kill()
		<-p.exited
	}
}
