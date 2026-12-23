package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/transport"
)

// version is one loaded version of a game: a game process the runtime
// starts or attaches to, or a WASM module. New rooms start on the game's
// current version; a version a newer one replaced drains, keeping its
// rooms until they end, and then unloads.
type version struct {
	g    *game
	n    uint64 // the version's number within its game, from 1
	spec Spec
	log  *slog.Logger

	ctx    context.Context // ends when the version stops
	cancel context.CancelFunc
	done   chan struct{} // closed once run has returned

	ready     chan struct{} // closed once the version first connects or loads
	readyOnce sync.Once
	startOnce sync.Once
	// strict ends run at the first failure before the version is ready,
	// for a version an admin loads, which must come up at once. err says
	// why it did not; it is set before done closes.
	strict bool
	err    error
	// adopted is the connection to a game process a handover passed on,
	// which run serves first.
	adopted *adoption

	// Guarded by g.mu.
	conn     *gameConn   // a game process's connection; nil while not connected
	module   *wasmModule // a WASM game's module; nil while not loaded
	info     gameInfo
	proc     *process // the game process the runtime runs, if any
	refs     int      // rooms on the version and room creations under way
	draining bool     // a newer version took over; unloads once refs is 0
	handover bool     // stopping for a core that takes over
	// loading means LoadVersion has not yet made the version current. A
	// handover leaves such a version out and stops it, so LoadVersion
	// reports it failed with ErrClosing.
	loading bool
}

const (
	// lastDetachWait is how long a detach may still take once a freeze has
	// run out of time. A game that works answers at once, even while one of
	// its rooms hangs, and so keeps its other rooms.
	lastDetachWait = time.Second
	// silentStopTimeout is how long a game process that did not take a
	// detach has after SIGTERM before it is killed. It most likely hangs,
	// and the freeze waits for it.
	silentStopTimeout = time.Second
)

// adoption is a game process connection taken over from another core.
type adoption struct {
	conn     *gameConn
	readDone chan struct{}
	proc     *process // the process, when the old core had started it
}

func newVersion(g *game, n uint64, spec Spec) *version {
	ctx, cancel := context.WithCancel(context.Background())
	return &version{
		g: g, n: n, spec: spec,
		log:    g.log.With("version", n),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
		ready:  make(chan struct{}),
	}
}

func (v *version) cfg() Config { return v.g.rt.cfg }

// markReady records that the version came up.
func (v *version) markReady() { v.readyOnce.Do(func() { close(v.ready) }) }

func (v *version) isReady() bool {
	select {
	case <-v.ready:
		return true
	default:
		return false
	}
}

// location says where the version's rooms run, for the room directory.
func (v *version) location() string {
	if v.spec.isWASM() {
		return "wasm:" + v.spec.WASM
	}
	return "process:" + v.spec.Socket
}

// run keeps the version connected, or its module loaded, until its
// context ends, starting or reaching the game again after it is lost. A
// draining version that is lost unloads instead.
func (v *version) run() {
	defer v.finish()
	if v.spec.isWASM() {
		v.runWASM()
		return
	}
	ctx := v.ctx
	delay := v.cfg().RestartDelay
	for {
		var proc *process
		var conn *gameConn
		var readDone chan struct{}
		var err error
		adopted := v.adopted != nil
		if adopted {
			proc, conn, readDone = v.adopted.proc, v.adopted.conn, v.adopted.readDone
			v.adopted = nil
		} else {
			if v.spec.spawned() {
				reclaim(ctx, v.spec.Socket, v.cfg().StopTimeout, v.log)
				if proc, err = startProcess(v.spec, v.cfg().StoreSocket); err != nil {
					v.log.Error("game process did not start", "err", err)
				} else {
					v.log.Info("game process started", "pid", proc.pid())
				}
			}
			if proc != nil || !v.spec.spawned() {
				conn, readDone, err = v.connect(ctx, proc)
				if err != nil && ctx.Err() == nil {
					v.log.Warn("game not reachable", "socket", v.spec.Socket, "err", err)
				}
			}
		}
		if conn == nil {
			if proc != nil {
				proc.stop(v.cfg().StopTimeout)
			}
			if v.strict && !v.isReady() {
				v.err = err
				return
			}
		} else {
			if !adopted { // Adopt installed it
				v.install(conn, proc)
			}
			connected := time.Now()
			if lost := v.serve(ctx, conn, readDone, proc); !lost {
				return // the version stopped
			}
			if time.Since(connected) >= stableAfter {
				delay = v.cfg().RestartDelay
			}
		}
		if ctx.Err() != nil || v.isDraining() {
			return
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		delay = min(delay*2, v.cfg().MaxRestartDelay)
	}
}

// install makes conn the version's connection, to proc when the runtime
// runs the process, and marks the version ready.
func (v *version) install(conn *gameConn, proc *process) {
	v.g.mu.Lock()
	v.conn, v.proc = conn, proc
	info := v.info
	v.g.mu.Unlock()
	v.markReady()
	v.log.Info("game connected", "game_version", info.version, "state_version", info.stateVersion, "tick", info.tick)
}

func (v *version) isDraining() bool {
	v.g.mu.Lock()
	defer v.g.mu.Unlock()
	return v.draining
}

// connect reaches the game on its socket and asks it to describe itself.
// For a process the runtime started it keeps trying until StartTimeout
// passes or the process exits. On success the connection's reader runs,
// and readDone closes once it is lost, with the reason in readErr.
func (v *version) connect(ctx context.Context, proc *process) (*gameConn, chan struct{}, error) {
	var nc net.Conn
	var d net.Dialer
	deadline := time.Now().Add(v.cfg().StartTimeout)
	for {
		dctx, cancel := context.WithTimeout(ctx, time.Second)
		c, err := d.DialContext(dctx, "unix", v.spec.Socket)
		cancel()
		if err == nil {
			nc = c
			break
		}
		if proc == nil || time.Now().After(deadline) {
			return nil, nil, err
		}
		t := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, nil, ctx.Err()
		case <-proc.exited:
			t.Stop()
			return nil, nil, fmt.Errorf("the process exited: %w", proc.err)
		case <-t.C:
		}
	}

	conn := newGameConn(transport.NewStream(nc), v.cfg().WriteTimeout)
	readDone := make(chan struct{})
	go func() {
		conn.readErr = conn.readLoop(func(m protocol.Message) { v.g.processHostCall(conn, m) })
		close(readDone)
	}()

	cctx, cancel := context.WithTimeout(ctx, v.cfg().CallTimeout)
	defer cancel()
	body, err := conn.call(cctx, protocol.Target{}, contract.Describe,
		map[string]any{"versions": []any{contract.Version}})
	info, err := v.g.parseInfo(body, err)
	if err != nil {
		conn.close()
		<-readDone
		return nil, nil, err
	}
	v.g.mu.Lock()
	v.info = info
	v.g.mu.Unlock()
	return conn, readDone, nil
}

// serve waits until the connection is lost, the process exits or the
// version stops. lost reports the first two, after the version's rooms
// have closed and its process has stopped. A version that stops for a
// handover detaches from the game and leaves its process running, unless
// the game does not take the detach; otherwise its process stops.
func (v *version) serve(ctx context.Context, conn *gameConn, readDone chan struct{}, proc *process) (lost bool) {
	var exited <-chan struct{}
	if proc != nil {
		exited = proc.exited
	}
	select {
	case <-ctx.Done():
		v.g.mu.Lock()
		handover := v.handover
		v.conn = nil
		if !handover {
			v.proc = nil // a process handed over stays for Freeze to pass on
		}
		v.g.mu.Unlock()
		if handover {
			if !v.detach(conn, readDone) && proc != nil {
				// The next core gets no process, so it starts one.
				proc.stop(silentStopTimeout)
				v.g.mu.Lock()
				v.proc = nil
				v.g.mu.Unlock()
			}
			return false
		}
		conn.close()
		<-readDone
		if proc != nil {
			proc.stop(v.cfg().StopTimeout)
		}
		return false
	case <-readDone:
		v.log.Warn("game connection lost", "err", conn.readErr)
	case <-exited:
		v.log.Warn("game process exited", "err", proc.err)
		conn.close()
		<-readDone
	}
	v.lose(conn)
	if proc != nil {
		proc.stop(v.cfg().StopTimeout)
	}
	return true
}

// detach tells the game that another core takes over its rooms, so it
// keeps them, and drops the connection. It reports whether the game
// answered.
func (v *version) detach(conn *gameConn, readDone chan struct{}) bool {
	ctx, cancel := context.WithTimeout(context.Background(), v.cfg().CallTimeout)
	defer cancel()
	defer context.AfterFunc(v.g.callCtx, func() {
		t := time.NewTimer(lastDetachWait)
		defer t.Stop()
		select {
		case <-t.C:
			cancel()
		case <-ctx.Done():
		}
	})()
	_, err := conn.call(ctx, protocol.Target{}, contract.Detach, nil)
	conn.close()
	<-readDone
	if err != nil {
		v.log.Warn("game did not take the detach; its rooms are lost", "err", err)
		return false
	}
	v.log.Info("game detached for a handover")
	return true
}

// lose closes every room of the version on a lost connection without
// telling the game.
func (v *version) lose(conn *gameConn) {
	g := v.g
	g.mu.Lock()
	if v.conn == conn {
		v.conn, v.proc = nil, nil
	}
	var rooms []*room
	for _, r := range g.rooms {
		if r.v == v {
			rooms = append(rooms, r)
		}
	}
	g.mu.Unlock()
	for _, r := range rooms {
		r.lose()
	}
	for _, r := range rooms {
		<-r.done
	}
}

// finish forgets the stopped version.
func (v *version) finish() {
	g := v.g
	g.mu.Lock()
	if i := slices.Index(g.versions, v); i >= 0 {
		g.versions = slices.Delete(g.versions, i, i+1)
	}
	if g.current == v {
		g.current = nil
	}
	draining := v.draining
	g.mu.Unlock()
	if draining {
		v.log.Info("game version unloaded")
	}
	close(v.done)
}

// start runs the version, once.
func (v *version) start() { v.startOnce.Do(func() { go v.run() }) }

// stop stops the version and waits for it; it must have started.
func (v *version) stop() {
	v.cancel()
	<-v.done
}
