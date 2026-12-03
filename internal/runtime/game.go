package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/registry"
	"github.com/goforgames/gopherserver/internal/transport"
)

// gameInfo is what a game declares about itself when the core connects.
type gameInfo struct {
	version      string        // the game's version
	stateVersion uint64        // the version of its room state
	tick         time.Duration // time between ticks; 0 means no ticks
}

// game runs one game: it keeps its process reachable, answers create
// requests at the game's bus address and owns the game's rooms.
type game struct {
	rt      *Runtime
	spec    Spec
	log     *slog.Logger
	sub     bus.Subscription
	busDone chan struct{} // closed once serveBus has returned

	mu      sync.Mutex
	conn    *gameConn // nil while the game is not connected
	info    gameInfo
	rooms   map[uint64]*room
	closing bool
	work    sync.WaitGroup // room creations and room loops
}

func newGame(rt *Runtime, spec Spec) (*game, error) {
	sub, err := rt.cfg.Bus.Subscribe(bus.Game(spec.ID), rt.cfg.RoomBuffer)
	if err != nil {
		return nil, err
	}
	g := &game{
		rt:      rt,
		spec:    spec,
		log:     rt.cfg.Logger.With("game", spec.Name),
		sub:     sub,
		busDone: make(chan struct{}),
		rooms:   make(map[uint64]*room),
	}
	go g.serveBus()
	return g, nil
}

// run keeps the game connected until ctx ends, then shuts it down.
func (g *game) run(ctx context.Context) {
	delay := g.rt.cfg.RestartDelay
	for {
		var proc *process
		if g.spec.spawned() {
			p, err := startProcess(g.spec, g.rt.cfg.StoreSocket)
			if err != nil {
				g.log.Error("game process did not start", "err", err)
			} else {
				proc = p
				g.log.Info("game process started", "pid", p.pid())
			}
		}
		var conn *gameConn
		var readDone chan struct{}
		if proc != nil || !g.spec.spawned() {
			var err error
			conn, readDone, err = g.connect(ctx, proc)
			if err != nil && ctx.Err() == nil {
				g.log.Warn("game not reachable", "socket", g.spec.Socket, "err", err)
			}
		}
		if conn == nil {
			if proc != nil {
				proc.stop(g.rt.cfg.StopTimeout)
			}
		} else {
			connected := time.Now()
			if lost := g.serve(ctx, conn, readDone, proc); !lost {
				return // ctx ended; serve shut everything down
			}
			if time.Since(connected) >= stableAfter {
				delay = g.rt.cfg.RestartDelay
			}
		}
		if ctx.Err() != nil {
			g.stopBus()
			g.work.Wait()
			return
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			g.stopBus()
			g.work.Wait()
			return
		case <-t.C:
		}
		delay = min(delay*2, g.rt.cfg.MaxRestartDelay)
	}
}

// connect reaches the game on its socket and asks it to describe itself.
// For a process the runtime started it keeps trying until StartTimeout
// passes or the process exits. On success the connection's reader runs,
// and readDone closes once it is lost, with the reason in readErr.
func (g *game) connect(ctx context.Context, proc *process) (*gameConn, chan struct{}, error) {
	var nc net.Conn
	var d net.Dialer
	deadline := time.Now().Add(g.rt.cfg.StartTimeout)
	for {
		dctx, cancel := context.WithTimeout(ctx, time.Second)
		c, err := d.DialContext(dctx, "unix", g.spec.Socket)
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

	conn := newGameConn(transport.NewStream(nc), g.rt.cfg.WriteTimeout)
	readDone := make(chan struct{})
	go func() {
		conn.readErr = conn.readLoop(func(m protocol.Message) { g.hostCall(conn, m) })
		close(readDone)
	}()

	cctx, cancel := context.WithTimeout(ctx, g.rt.cfg.CallTimeout)
	defer cancel()
	body, err := conn.call(cctx, protocol.Target{}, contract.Describe,
		map[string]any{"versions": []any{contract.Version}})
	info, err := g.parseInfo(body, err)
	if err != nil {
		conn.close()
		<-readDone
		return nil, nil, err
	}

	g.mu.Lock()
	g.conn, g.info = conn, info
	g.mu.Unlock()
	g.log.Info("game connected", "version", info.version, "state_version", info.stateVersion,
		"tick", info.tick)
	return conn, readDone, nil
}

// parseInfo checks the game's answer to describe.
func (g *game) parseInfo(body any, err error) (gameInfo, error) {
	if err != nil {
		return gameInfo{}, fmt.Errorf("describe: %w", err)
	}
	a := contract.ReadArgs(body)
	version, name := a.Uint("version"), a.Str("name")
	info := gameInfo{version: a.Str("game_version"), stateVersion: a.Uint("state_version")}
	tickMs, _ := a.OptUint("tick_ms")
	if a.Err != nil {
		return gameInfo{}, fmt.Errorf("describe: %w", a.Err)
	}
	switch {
	case version != contract.Version:
		return gameInfo{}, fmt.Errorf("describe: the game speaks contract version %d, not %d", version, contract.Version)
	case name != g.spec.Name:
		return gameInfo{}, fmt.Errorf("describe: the game is %q, not %q", name, g.spec.Name)
	case tickMs > uint64(time.Hour/time.Millisecond):
		return gameInfo{}, fmt.Errorf("describe: tick_ms %d is too long", tickMs)
	}
	info.tick = time.Duration(tickMs) * time.Millisecond
	return info, nil
}

// serve waits until the connection is lost, the process exits or ctx ends.
// lost reports the first two, after the game's rooms have closed and its
// process has stopped; otherwise the game has shut down.
func (g *game) serve(ctx context.Context, conn *gameConn, readDone chan struct{}, proc *process) (lost bool) {
	var exited <-chan struct{}
	if proc != nil {
		exited = proc.exited
	}
	select {
	case <-ctx.Done():
		g.shutdown(conn, readDone, proc)
		return false
	case <-readDone:
		g.log.Warn("game connection lost", "err", conn.readErr)
	case <-exited:
		g.log.Warn("game process exited", "err", proc.err)
		conn.close()
		<-readDone
	}
	g.lose(conn)
	if proc != nil {
		proc.stop(g.rt.cfg.StopTimeout)
	}
	return true
}

// lose closes every room of a lost connection without telling the game.
func (g *game) lose(conn *gameConn) {
	g.mu.Lock()
	if g.conn == conn {
		g.conn = nil
	}
	rooms := g.roomsLocked()
	g.mu.Unlock()
	for _, r := range rooms {
		r.lose()
	}
	for _, r := range rooms {
		<-r.done
	}
}

// shutdown stops taking create requests, closes every room, telling the
// game, then drops the connection and stops the process.
func (g *game) shutdown(conn *gameConn, readDone chan struct{}, proc *process) {
	g.stopBus()
	g.mu.Lock()
	rooms := g.roomsLocked()
	g.mu.Unlock()
	for _, r := range rooms {
		r.requestClose(contract.ReasonShutdown)
	}
	g.work.Wait()
	g.mu.Lock()
	g.conn = nil
	g.mu.Unlock()
	conn.close()
	<-readDone
	if proc != nil {
		proc.stop(g.rt.cfg.StopTimeout)
	}
}

// stopBus stops answering at the game's address and waits for room
// creations under way.
func (g *game) stopBus() {
	g.mu.Lock()
	g.closing = true
	g.mu.Unlock()
	g.sub.Close()
	<-g.busDone
}

func (g *game) roomsLocked() []*room {
	rooms := make([]*room, 0, len(g.rooms))
	for _, r := range g.rooms {
		rooms = append(rooms, r)
	}
	return rooms
}

// serveBus answers the requests clients send to the game's address until
// its subscription closes.
func (g *game) serveBus() {
	defer close(g.busDone)
	for e := range g.sub.C() {
		m := e.Message
		switch {
		case m.Kind == protocol.KindRequest && m.Name == contract.ClientCreateRoom:
			g.mu.Lock()
			closing := g.closing
			if !closing {
				g.work.Add(1)
			}
			g.mu.Unlock()
			if closing {
				g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is shutting down"})
				continue
			}
			go func() {
				defer g.work.Done()
				g.createRoom(e)
			}()
		case m.Kind == protocol.KindRequest || m.Kind == protocol.KindMessage:
			g.rt.answerError(e, protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "no such game request"})
		}
	}
}

// createRoom creates a room for the client that sent e and joins it.
func (g *game) createRoom(e bus.Envelope) {
	session, ok := e.From.SessionID()
	if !ok {
		return
	}
	g.mu.Lock()
	conn, info := g.conn, g.info
	g.mu.Unlock()
	if conn == nil {
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is not running"})
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), g.rt.cfg.CallTimeout)
	defer cancel()
	id, err := g.rt.cfg.Registry.NewID(ctx)
	if err != nil {
		g.log.Error("new room ID", "err", err)
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "no room ID"})
		return
	}
	target := roomTarget(id)
	if _, err := conn.call(ctx, target, contract.RoomCreated, map[string]any{"options": e.Message.Body}); err != nil {
		g.rt.replyError(e, g.errorFor(err))
		return
	}
	sub, err := g.rt.cfg.Bus.Subscribe(bus.Room(id), g.rt.cfg.RoomBuffer)
	if err != nil {
		g.log.Error("room address", "room", id, "err", err)
		_, _ = conn.call(ctx, target, contract.RoomClosing, map[string]any{"reason": contract.ReasonClosed})
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the room could not open"})
		return
	}
	r := newRoom(g, conn, info, id, sub)

	g.mu.Lock()
	if g.conn != conn || g.closing {
		g.mu.Unlock()
		sub.Close()
		_, _ = conn.call(ctx, target, contract.RoomClosing, map[string]any{"reason": contract.ReasonShutdown})
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is not running"})
		return
	}
	g.rooms[id] = r
	g.work.Add(1)
	g.mu.Unlock()
	g.rt.cfg.Registry.Add(registry.Room{ID: id, Game: g.spec.Name, Version: info.version, Location: g.location()})
	r.events.push(creatorJoin{e: e, session: session})
	go func() {
		defer g.work.Done()
		r.run()
	}()
}

// location says where the game's rooms run, for the room directory.
func (g *game) location() string { return "process:" + g.spec.Socket }

// removeRoom forgets r once it has closed.
func (g *game) removeRoom(r *room) {
	g.mu.Lock()
	if g.rooms[r.id] == r {
		delete(g.rooms, r.id)
	}
	g.mu.Unlock()
	g.rt.cfg.Registry.Remove(r.id)
}

// roomOn returns room id while it lives on conn.
func (g *game) roomOn(conn *gameConn, id uint64) *room {
	g.mu.Lock()
	defer g.mu.Unlock()
	r := g.rooms[id]
	if r == nil || r.conn != conn {
		return nil
	}
	return r
}

func (g *game) sessionEnded(session string) {
	g.mu.Lock()
	rooms := g.roomsLocked()
	g.mu.Unlock()
	for _, r := range rooms {
		if r.isMember(session) {
			r.events.push(playerGone{session: session})
		}
	}
}

// errorFor turns a failed call to the game into the error a client gets.
// A game's own error passes through unless its code would end a client's
// connection.
func (g *game) errorFor(err error) protocol.ErrorBody {
	var eb protocol.ErrorBody
	switch {
	case errors.As(err, &eb):
		switch eb.Code {
		case protocol.CodeBadFrame, protocol.CodeFrameTooLarge, protocol.CodeProtocolViolation,
			protocol.CodeUnsupportedVersion, protocol.CodeResumeRejected:
			return protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game failed"}
		}
		return eb
	case errors.Is(err, errUnsendable):
		return protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: unsendableText}
	case errors.Is(err, errConnLost):
		return protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is not running"}
	case errors.Is(err, context.DeadlineExceeded):
		g.log.Warn("game did not answer in time")
		return protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game did not answer"}
	}
	g.log.Warn("call to game failed", "err", err)
	return protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game failed"}
}

// hostCall handles a request or message from the game, on the
// connection's reader.
func (g *game) hostCall(conn *gameConn, m protocol.Message) {
	var r *room
	if m.Target.Type == protocol.TargetRoom {
		r = g.roomOn(conn, m.Target.ID)
	}
	answer := func(body any, eb *protocol.ErrorBody) {
		if m.Kind != protocol.KindRequest {
			if eb != nil {
				g.log.Warn("host call failed", "call", m.Name, "room", m.Target.ID, "err", eb)
			}
			return
		}
		if eb != nil {
			_ = conn.replyError(m, *eb)
			return
		}
		_ = conn.reply(m, body)
	}
	fail := func(code protocol.Code, text string) {
		answer(nil, &protocol.ErrorBody{Code: code, Text: text})
	}

	if m.Name == contract.Log {
		a := contract.ReadArgs(m.Body)
		level, text := a.Str("level"), a.Str("message")
		if a.Err != nil {
			fail(protocol.CodeBadRequest, a.Err.Error())
			return
		}
		g.gameLog(level, text, m.Target)
		answer(nil, nil)
		return
	}
	switch m.Name {
	case contract.Send, contract.Broadcast, contract.SetTimer, contract.CancelTimer, contract.CloseRoom:
	default:
		fail(protocol.CodeNotFound, "no host call "+strconv.Quote(m.Name))
		return
	}
	if r == nil {
		fail(protocol.CodeNotFound, "no such room")
		return
	}
	a := contract.ReadArgs(m.Body)
	switch m.Name {
	case contract.Send:
		player, name, body := a.Str("player"), a.Str("name"), a.Any("body")
		if a.Err != nil {
			fail(protocol.CodeBadRequest, a.Err.Error())
			return
		}
		if !r.send(player, name, body) {
			fail(protocol.CodeNotFound, "the player is not in the room")
			return
		}
		answer(nil, nil)
	case contract.Broadcast:
		name, body, except := a.Str("name"), a.Any("body"), a.Strings("except")
		if a.Err != nil {
			fail(protocol.CodeBadRequest, a.Err.Error())
			return
		}
		r.broadcast(name, body, except)
		answer(nil, nil)
	case contract.SetTimer:
		name, delay := a.Str("name"), a.Uint("delay_ms")
		if a.Err == nil && delay > uint64(24*time.Hour/time.Millisecond) {
			a.Err = errors.New(`"delay_ms" is longer than a day`)
		}
		if a.Err != nil {
			fail(protocol.CodeBadRequest, a.Err.Error())
			return
		}
		id, ok := r.setTimer(name, time.Duration(delay)*time.Millisecond)
		if !ok {
			fail(protocol.CodeNotFound, "the room is closing")
			return
		}
		answer(map[string]any{"timer": id}, nil)
	case contract.CancelTimer:
		id := a.Uint("timer")
		if a.Err != nil {
			fail(protocol.CodeBadRequest, a.Err.Error())
			return
		}
		answer(map[string]any{"cancelled": r.cancelTimer(id)}, nil)
	case contract.CloseRoom:
		reason, _ := a.OptStr("reason")
		if a.Err != nil {
			fail(protocol.CodeBadRequest, a.Err.Error())
			return
		}
		if reason == "" {
			reason = contract.ReasonClosed
		}
		r.requestClose(reason)
		answer(nil, nil)
	}
}

// gameLog writes a log line from the game.
func (g *game) gameLog(level, text string, target protocol.Target) {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	log := g.log
	if target.Type == protocol.TargetRoom {
		log = log.With("room", target.ID)
	}
	log.Log(context.Background(), l, text, "source", "game")
}

func roomTarget(id uint64) protocol.Target {
	return protocol.Target{Type: protocol.TargetRoom, ID: id}
}
