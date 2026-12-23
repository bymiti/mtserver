package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
)

// adoptedPoll is how often the runtime checks whether a game process it
// adopted from another core is still running.
const adoptedPoll = 100 * time.Millisecond

// reclaimKillWait bounds the wait for a game process left behind to let
// go of its socket once it has been killed.
const reclaimKillWait = 2 * time.Second

// process is a game process the runtime runs: one it started, or one a
// core that handed over to it had started.
type process struct {
	p      *os.Process
	exited chan struct{} // closed once the process has exited
	err    error         // why it exited, when known; set before exited is closed
}

// coreVars are the core's own settings that a game process does not
// inherit: the ones that hold credentials, and the ones that would make
// sense only to a core. Every other variable passes on, since the core's
// environment is where an operator sets what a game reads.
var coreVars = []string{
	"MTSERVER_POSTGRES_URL",
	"MTSERVER_REDIS_URL",
	"MTSERVER_ADMIN_TOKEN",
	"MTSERVER_ADMIN_ADDR",
	"MTSERVER_HANDOVER_SOCKET",
	"MTSERVER_TAKE_OVER",
	"MTSERVER_CORE_COMMAND",
}

// inheritedEnv returns environ, the core's environment, without coreVars.
// This keeps a game that prints or reports its environment from leaking
// them. It does not contain a hostile game, which runs as the same user.
func inheritedEnv(environ []string) []string {
	return slices.DeleteFunc(environ, func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return slices.Contains(coreVars, name)
	})
}

// startProcess starts spec's command with the core's environment, without
// the core's own settings, and the game's name and the game and store socket
// paths. Its output goes to the core's.
func startProcess(spec Spec, storeSocket string) (*process, error) {
	cmd := exec.CommandContext(context.Background(), spec.Command, spec.Args...) // stopped by stop, by signal
	cmd.Env = append(inheritedEnv(os.Environ()), spec.Env...)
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

// reclaim stops a game process that an earlier core started on socket and
// left running when it died without handing over. Such a process still
// listens there, so a process started in its place could not, and it
// still holds whatever its lost connection left it. It is found through
// the socket, which only the core's started games listen on, so a
// recycled process ID cannot point at another process. It gets SIGTERM,
// and SIGKILL once stopTimeout has passed; reclaim returns once nothing
// answers on the socket, or the wait for that runs out. A socket nobody
// answers on, or whose owner cannot be found, is left alone.
func reclaim(ctx context.Context, socket string, stopTimeout time.Duration, log *slog.Logger) {
	pid, err := socketOwner(ctx, socket)
	if err != nil || pid == os.Getpid() {
		return
	}
	p, err := os.FindProcess(pid)
	if err != nil {
		return
	}
	log.Warn("stopping a game process an earlier core left running", "socket", socket, "pid", pid)
	_ = p.Signal(syscall.SIGTERM)
	if socketReleased(ctx, socket, pid, stopTimeout) {
		return
	}
	log.Warn("the game process left running did not stop; killing it", "pid", pid)
	_ = p.Kill()
	if !socketReleased(ctx, socket, pid, reclaimKillWait) {
		log.Error("the game process left running still holds its socket", "socket", socket, "pid", pid)
	}
}

// socketReleased waits until process pid no longer answers on socket, for
// at most d, and reports whether it stopped. It watches the socket rather
// than the process, which may stay a zombie until whoever inherited it
// reaps it.
func socketReleased(ctx context.Context, socket string, pid int, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for {
		if owner, err := socketOwner(ctx, socket); err != nil || owner != pid {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		t := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return false
		case <-t.C:
		}
	}
}
