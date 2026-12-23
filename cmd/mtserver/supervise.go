package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
)

// superviseUntilSignal runs the supervisor until SIGINT or SIGTERM, with
// SIGHUP updating the core.
func superviseUntilSignal(getenv func(string) string, logger *slog.Logger) error {
	sigs := make(chan os.Signal, 4)
	signal.Notify(sigs, syscall.SIGHUP, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)
	return supervise(getenv, os.Environ(), sigs, logger)
}

// supervise runs a core with the environment environ, which configures
// it as getenv reads it. On SIGHUP it starts the core command again with
// take-over set: the new core takes over from the running one on the
// handover socket, and the old one exits. A new core that fails leaves
// the running one serving. SIGINT and SIGTERM pass to the cores, and
// supervise returns once they have stopped. It also returns when the
// running core exits by itself.
//
// The supervisor reaps the game processes an old core leaves running, so
// the core that adopted them sees them exit.
func supervise(getenv func(string) string, environ []string, sigs <-chan os.Signal, logger *slog.Logger) error {
	cfg, err := loadConfig(func(k string) string {
		if k == envTakeOver {
			return ""
		}
		return getenv(k)
	})
	if err != nil {
		return err
	}
	if cfg.handoverSocket == "" {
		return fmt.Errorf("supervise needs %s", envHandoverSocket)
	}
	command := getenv(envCoreCommand)
	if command == "" {
		if command, err = os.Executable(); err != nil {
			return fmt.Errorf("supervise: finding the core program: %w", err)
		}
	}
	var env []string
	for _, kv := range environ {
		if !strings.HasPrefix(kv, envTakeOver+"=") {
			env = append(env, kv)
		}
	}

	becomeSubreaper()
	r := newReaper()
	go r.run()

	cur, err := r.start(command, env)
	if err != nil {
		return err
	}
	logger.Info("supervisor started the core", "pid", cur.pid)
	var next *coreProcess
	for {
		var nextDone <-chan struct{}
		if next != nil {
			nextDone = next.done
		}
		select {
		case s := <-sigs:
			if s == syscall.SIGHUP {
				if next != nil {
					logger.Warn("a core update is already under way")
					continue
				}
				if next, err = r.start(command, append(env, envTakeOver+"=true")); err != nil {
					logger.Error("starting the new core", "err", err)
					next = nil
					continue
				}
				logger.Info("supervisor started a new core to take over", "pid", next.pid, "from", cur.pid)
				continue
			}
			logger.Info("supervisor stopping", "signal", s)
			cur.signal(s)
			if next != nil {
				next.signal(s)
				<-next.done
			}
			<-cur.done
			return cur.exitErr()
		case <-cur.done:
			if next == nil {
				return fmt.Errorf("the core exited by itself: %w", errOr(cur.exitErr(), errors.New("exit status 0")))
			}
			if err := cur.exitErr(); err != nil {
				logger.Warn("the old core failed during the update", "pid", cur.pid, "err", err)
			} else {
				logger.Info("core updated", "pid", next.pid, "from", cur.pid)
			}
			cur, next = next, nil
		case <-nextDone:
			logger.Error("the new core failed; the running core carries on", "pid", next.pid, "err", errOr(next.exitErr(), errors.New("exit status 0")))
			next = nil
		}
	}
}

func errOr(err, otherwise error) error {
	if err != nil {
		return err
	}
	return otherwise
}

// coreProcess is a core the supervisor started.
type coreProcess struct {
	pid    int
	p      *os.Process
	done   chan struct{}      // closed once the core has exited
	status syscall.WaitStatus // set before done is closed
}

func (c *coreProcess) signal(s os.Signal) { _ = c.p.Signal(s) }

// exitErr says how the core exited; nil means status 0.
func (c *coreProcess) exitErr() error {
	switch {
	case c.status.Signaled():
		return fmt.Errorf("killed by %v", c.status.Signal())
	case c.status.ExitStatus() != 0:
		return fmt.Errorf("exit status %d", c.status.ExitStatus())
	}
	return nil
}

// reaper waits for every child of the supervisor: the cores it starts and
// the game processes it inherits from cores that exited.
type reaper struct {
	mu    sync.Mutex
	cores map[int]*coreProcess
	kick  chan struct{} // wakes run after a start, when it found no child
}

func newReaper() *reaper {
	return &reaper{cores: make(map[int]*coreProcess), kick: make(chan struct{}, 1)}
}

// start starts the core command. Each core gets a process group of its
// own, so a signal to the supervisor's group reaches the supervisor only,
// which passes it on.
func (r *reaper) start(command string, env []string) (*coreProcess, error) {
	// The lock keeps run from reaping the core before it is known.
	r.mu.Lock()
	defer r.mu.Unlock()
	p, err := os.StartProcess(command, []string{command}, &os.ProcAttr{
		Env:   env,
		Files: []*os.File{os.Stdin, os.Stdout, os.Stderr},
		Sys:   &syscall.SysProcAttr{Setpgid: true},
	})
	if err != nil {
		return nil, fmt.Errorf("supervise: starting %s: %w", command, err)
	}
	c := &coreProcess{pid: p.Pid, p: p, done: make(chan struct{})}
	r.cores[p.Pid] = c
	select {
	case r.kick <- struct{}{}:
	default:
	}
	return c, nil
}

// run reaps children for as long as the supervisor runs.
func (r *reaper) run() {
	for {
		var ws syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &ws, 0, nil)
		switch {
		case errors.Is(err, syscall.EINTR):
			continue
		case err != nil: // no children until the next start
			<-r.kick
			continue
		}
		r.mu.Lock()
		c := r.cores[pid]
		delete(r.cores, pid)
		r.mu.Unlock()
		if c != nil {
			c.status = ws
			_ = c.p.Release()
			close(c.done)
		}
	}
}
