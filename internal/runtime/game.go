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
	conn    *gameConn   // a game process's connection; nil while not connected
	module  *wasmModule // a WASM game's module; nil while not loaded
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

// run keeps the game connected, or its WASM module loaded, until ctx
// ends, then shuts it down.
func (g *game) run(ctx context.Context) {
	if g.spec.isWASM() {
		g.runWASM(ctx)
		return
	}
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
		conn.readErr = conn.readLoop(func(m protocol.Message) { g.processHostCall(conn, m) })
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

// shutdown closes every room, telling the game, then drops the connection
// and stops the process.
func (g *game) shutdown(conn *gameConn, readDone chan struct{}, proc *process) {
	g.closeRooms()
	g.mu.Lock()
	g.conn = nil
	g.mu.Unlock()
	conn.close()
	<-readDone
	if proc != nil {
		proc.stop(g.rt.cfg.StopTimeout)
	}
}

// closeRooms stops taking create requests and closes every room, telling
// the game, and returns once they have closed.
func (g *game) closeRooms() {
	g.stopBus()
	g.mu.Lock()
	rooms := g.roomsLocked()
	g.mu.Unlock()
	for _, r := range rooms {
		r.requestClose(contract.ReasonShutdown)
	}
	g.work.Wait()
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
			options, settings, err := parseCreate(m.Body)
			if err != nil {
				g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: err.Error()})
				continue
			}
			g.startCreate(e, createSpec{options: options, settings: settings})
		case m.Kind == protocol.KindRequest && m.Name == contract.ClientListRooms:
			g.listRooms(e)
		case m.Kind == protocol.KindRequest && m.Name == contract.ClientQuickJoin:
			g.startQuickJoin(e)
		case m.Kind == protocol.KindRequest || m.Kind == protocol.KindMessage:
			g.rt.answerError(e, protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "no such game request"})
		}
	}
}

// createRoom creates a room for the client that sent e, as c says, and
// joins it.
func (g *game) createRoom(e bus.Envelope, c createSpec) {
	session, ok := e.From.SessionID()
	if !ok {
		return
	}
	g.mu.Lock()
	conn, mod, info := g.conn, g.module, g.info
	g.mu.Unlock()
	if conn == nil && mod == nil {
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
	// A game process's rooms share its connection; a WASM room gets an
	// instance of its own, freed when the room closes.
	var lnk link = conn
	var inst *instance
	if mod != nil {
		if inst, err = g.instantiate(mod, id); err != nil {
			g.log.Error("WASM instance did not start", "room", id, "err", err)
			g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the room could not open"})
			return
		}
		lnk = inst
	}
	abandon := func(reason string) {
		_, _ = lnk.call(ctx, roomTarget(id), contract.RoomClosing, map[string]any{"reason": reason})
		if inst != nil {
			inst.close()
		}
	}
	if _, err := lnk.call(ctx, roomTarget(id), contract.RoomCreated, map[string]any{"options": c.options}); err != nil {
		if inst != nil {
			inst.close()
		}
		g.rt.replyError(e, g.errorFor(err))
		return
	}
	sub, err := g.rt.cfg.Bus.Subscribe(bus.Room(id), g.rt.cfg.RoomBuffer)
	if err != nil {
		g.log.Error("room address", "room", id, "err", err)
		abandon(contract.ReasonClosed)
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the room could not open"})
		return
	}
	r := newRoom(g, lnk, info, id, sub, c.settings)
	r.creator = &creatorJoin{e: e, session: session}
	if inst != nil {
		r.release = inst.close
	}

	g.mu.Lock()
	if (inst == nil && g.conn != conn) || g.closing {
		g.mu.Unlock()
		sub.Close()
		abandon(contract.ReasonShutdown)
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is not running"})
		return
	}
	g.rooms[id] = r
	g.work.Add(1)
	g.mu.Unlock()
	if inst != nil {
		inst.open(r)
	}
	g.rt.cfg.Registry.Add(registry.Room{ID: id, Game: g.spec.Name, Version: info.version, Location: g.location()})
	go func() {
		defer g.work.Done()
		r.run()
	}()
}

// location says where the game's rooms run, for the room directory.
func (g *game) location() string {
	if g.spec.isWASM() {
		return "wasm:" + g.spec.WASM
	}
	return "process:" + g.spec.Socket
}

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
	if r == nil || r.link != link(conn) {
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
	case errors.Is(err, errInstanceLost):
		return protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game failed"}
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

// processHostCall handles a request or message from a game process, on
// the connection's reader, and answers a request on the connection.
func (g *game) processHostCall(conn *gameConn, m protocol.Message) {
	var r *room
	if m.Target.Type == protocol.TargetRoom {
		r = g.roomOn(conn, m.Target.ID)
	}
	body, eb := g.hostCall(r, m)
	switch {
	case m.Kind != protocol.KindRequest:
	case eb != nil:
		_ = conn.replyError(m, *eb)
	default:
		_ = conn.reply(m, body)
	}
}

// hostCall runs host call m for room r, the open room m names, or nil when
// it names none. It returns the answer, an error when the call failed; a
// failed one-way call is logged.
func (g *game) hostCall(r *room, m protocol.Message) (body any, eb *protocol.ErrorBody) {
	defer func() {
		if eb != nil && m.Kind != protocol.KindRequest {
			g.log.Warn("host call failed", "call", m.Name, "room", m.Target.ID, "err", eb)
		}
	}()
	fail := func(code protocol.Code, text string) *protocol.ErrorBody {
		return &protocol.ErrorBody{Code: code, Text: text}
	}

	if m.Name == contract.Log {
		a := contract.ReadArgs(m.Body)
		level, text := a.Str("level"), a.Str("message")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		g.gameLog(level, text, m.Target)
		return nil, nil
	}
	switch m.Name {
	case contract.Send, contract.Broadcast, contract.SetTimer, contract.CancelTimer, contract.CloseRoom,
		contract.SetRoomVars:
	default:
		return nil, fail(protocol.CodeNotFound, "no host call "+strconv.Quote(m.Name))
	}
	if r == nil {
		return nil, fail(protocol.CodeNotFound, "no such room")
	}
	a := contract.ReadArgs(m.Body)
	switch m.Name {
	case contract.Send:
		player, name, body, unreliable := a.Str("player"), a.Str("name"), a.Any("body"), a.OptBool("unreliable")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		if !r.send(player, name, body, unreliable) {
			return nil, fail(protocol.CodeNotFound, "the player is not in the room")
		}
	case contract.Broadcast:
		name, body, except, unreliable := a.Str("name"), a.Any("body"), a.Strings("except"), a.OptBool("unreliable")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		if unreliable {
			r.broadcastUnreliable(name, body, except)
		} else {
			r.broadcast(name, body, except)
		}
	case contract.SetTimer:
		name, delay := a.Str("name"), a.Uint("delay_ms")
		if a.Err == nil && delay > uint64(24*time.Hour/time.Millisecond) {
			a.Err = errors.New(`"delay_ms" is longer than a day`)
		}
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		id, ok := r.setTimer(name, time.Duration(delay)*time.Millisecond)
		if !ok {
			return nil, fail(protocol.CodeNotFound, "the room is closing")
		}
		return map[string]any{"timer": id}, nil
	case contract.CancelTimer:
		id := a.Uint("timer")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		return map[string]any{"cancelled": r.cancelTimer(id)}, nil
	case contract.CloseRoom:
		reason, _ := a.OptStr("reason")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		if reason == "" {
			reason = contract.ReasonClosed
		}
		r.requestClose(reason)
	case contract.SetRoomVars:
		if err := r.setVars(a.Any("vars"), ""); err != nil {
			return nil, fail(protocol.CodeBadRequest, err.Error())
		}
	}
	return nil, nil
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
