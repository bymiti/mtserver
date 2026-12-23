package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/registry"
)

// gameInfo is what a game declares about itself when the core connects.
type gameInfo struct {
	version      string        // the game's version
	stateVersion uint64        // the version of its room state
	tick         time.Duration // time between ticks; 0 means no ticks
}

// game runs one game: it keeps its loaded versions running, answers
// create requests at the game's bus address and owns the game's rooms.
type game struct {
	rt      *Runtime
	id      uint64
	name    string
	log     *slog.Logger
	sub     bus.Subscription
	busDone chan struct{} // closed once serveBus has returned
	// reclaimed closes once run has stopped the game processes earlier
	// cores left running for versions this runtime does not run.
	reclaimed chan struct{}
	// callCtx bounds the calls to the game about its rooms, and the events
	// its WASM rooms handle. cancelCalls ends it, and with it the calls
	// under way, once a freeze or closeRooms runs out of time.
	callCtx     context.Context
	cancelCalls context.CancelFunc

	mu       sync.Mutex
	versions []*version // loaded versions, oldest first
	current  *version   // the version new rooms start on; nil while none
	lastN    uint64     // the number of the last version loaded
	rooms    map[uint64]*room
	closing  bool
	creating int            // room creations under way, at most RoomBuffer
	work     sync.WaitGroup // room creations and room loops
}

func newGame(rt *Runtime, spec Spec) (*game, error) {
	sub, err := rt.cfg.Bus.Subscribe(bus.Game(spec.ID), rt.cfg.RoomBuffer)
	if err != nil {
		return nil, err
	}
	g := &game{
		rt:      rt,
		id:      spec.ID,
		name:    spec.Name,
		log:     rt.cfg.Logger.With("game", spec.Name),
		sub:     sub,
		busDone: make(chan struct{}),
		rooms:   make(map[uint64]*room),

		reclaimed: make(chan struct{}),
	}
	g.callCtx, g.cancelCalls = context.WithCancel(context.Background())
	v := g.addVersionLocked(spec)
	g.current = v
	go g.serveBus()
	return g, nil
}

// addVersionLocked adds a version that runs as spec, not started yet.
func (g *game) addVersionLocked(spec Spec) *version {
	g.lastN++
	v := newVersion(g, g.lastN, spec)
	g.versions = append(g.versions, v)
	return v
}

// run keeps the game's versions running until ctx ends, then closes the
// game's rooms, telling the game, and stops its versions.
func (g *game) run(ctx context.Context) {
	g.reclaimStrays(ctx)
	close(g.reclaimed)
	g.mu.Lock()
	versions := slices.Clone(g.versions)
	g.mu.Unlock()
	for _, v := range versions {
		v.start()
	}
	<-ctx.Done()
	g.closeRooms()
	g.stopVersions()
}

// reclaimStrays stops the game processes that earlier cores started for
// versions of the game loaded through the admin API, at
// game-<id>-<n>.sock beside the store socket, and left running when they
// died without handing over. A socket a loaded version runs on is left
// alone.
func (g *game) reclaimStrays(ctx context.Context) {
	if g.rt.cfg.StoreSocket == "" {
		return
	}
	prefix := fmt.Sprintf("game-%d-", g.id)
	paths, err := filepath.Glob(filepath.Join(filepath.Dir(g.rt.cfg.StoreSocket), prefix+"*.sock"))
	if err != nil {
		return
	}
	g.mu.Lock()
	used := make(map[string]bool, len(g.versions))
	for _, v := range g.versions {
		used[v.spec.Socket] = true
	}
	g.mu.Unlock()
	for _, p := range paths {
		n := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(p), prefix), ".sock")
		if _, err := strconv.ParseUint(n, 10, 64); err != nil || used[p] {
			continue
		}
		reclaim(ctx, p, g.rt.cfg.StopTimeout, g.log)
	}
}

// stopVersions stops every loaded version and waits for them. No version
// is added once the game is closing.
func (g *game) stopVersions() {
	g.mu.Lock()
	versions := slices.Clone(g.versions)
	g.mu.Unlock()
	for _, v := range versions {
		v.stop()
	}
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
	case name != g.name:
		return gameInfo{}, fmt.Errorf("describe: the game is %q, not %q", name, g.name)
	case tickMs > uint64(time.Hour/time.Millisecond):
		return gameInfo{}, fmt.Errorf("describe: tick_ms %d is too long", tickMs)
	}
	info.tick = time.Duration(tickMs) * time.Millisecond
	return info, nil
}

// closeRooms stops taking create requests and closes every room, telling
// the game, and returns once they have closed. The game has CallTimeout for
// all of it: a room first handles what clients already sent, and a game that
// hangs would otherwise use up the time of one call for each of those.
func (g *game) closeRooms() {
	defer time.AfterFunc(g.rt.cfg.CallTimeout, g.cancelCalls).Stop()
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
			g.startCreate(e, createSpec{options: options, settings: settings, join: options})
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
	// The room holds the current version from here on, so the version
	// cannot unload under it.
	g.mu.Lock()
	v := g.current
	if v == nil || g.closing || (v.conn == nil && v.module == nil) {
		g.mu.Unlock()
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is not running"})
		return
	}
	v.refs++
	conn, mod, info := v.conn, v.module, v.info
	g.mu.Unlock()
	opened := false
	defer func() {
		if !opened {
			g.release(v)
		}
	}()

	ctx, cancel := context.WithTimeout(g.callCtx, g.rt.cfg.CallTimeout)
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
		if inst, err = v.instantiate(mod, id); err != nil {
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
		} else if unanswered(err) {
			// The game may still open the room, which no one would use or
			// close. It handles this message after the creation.
			_ = lnk.notify(roomTarget(id), contract.RoomClosing, map[string]any{"reason": contract.ReasonClosed})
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
	r := newRoom(g, v, lnk, info, id, sub, c.settings)
	r.creator = &creatorJoin{e: e, session: session, body: c.join, creation: c.creation}
	if inst != nil {
		r.release = inst.close
	}

	g.mu.Lock()
	if (inst == nil && v.conn != conn) || g.closing {
		g.mu.Unlock()
		sub.Close()
		abandon(contract.ReasonShutdown)
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is not running"})
		return
	}
	g.rooms[id] = r
	g.work.Add(1)
	opened, c.creation.opened = true, true
	g.mu.Unlock()
	if inst != nil {
		inst.open(r)
	}
	g.rt.cfg.Registry.Add(registry.Room{ID: id, Game: g.name, Version: info.version, Location: v.location()})
	go func() {
		defer g.work.Done()
		r.run()
	}()
}

// release drops a reference on v, held by a room or a room creation. A
// draining version with none left unloads.
func (g *game) release(v *version) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.releaseLocked(v)
}

func (g *game) releaseLocked(v *version) {
	v.refs--
	if v.draining && v.refs == 0 {
		v.log.Info("game version drained")
		v.cancel()
	}
}

// removeRoom forgets r once it has closed.
func (g *game) removeRoom(r *room) {
	g.mu.Lock()
	if g.rooms[r.id] == r {
		delete(g.rooms, r.id)
		g.releaseLocked(r.v)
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

// silentText tells a client that the game did not answer its request.
const silentText = "the game did not answer"

// unanswered reports whether err is that of a call the game did not answer
// in time, or before a freeze ran out of time, though its link still
// works: the game may handle the call yet.
func unanswered(err error) bool {
	return (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) &&
		!errors.Is(err, errConnLost) && !errors.Is(err, errInstanceLost)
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
	case unanswered(err):
		g.log.Warn("game did not answer in time")
		return protocol.ErrorBody{Code: protocol.CodeInternal, Text: silentText}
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
		if a.Err == nil {
			a.Err = contract.CheckClientName(name)
		}
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		if !r.send(player, name, body, unreliable) {
			return nil, fail(protocol.CodeNotFound, "the player is not in the room")
		}
	case contract.Broadcast:
		name, body, except, unreliable := a.Str("name"), a.Any("body"), a.Strings("except"), a.OptBool("unreliable")
		if a.Err == nil {
			a.Err = contract.CheckClientName(name)
		}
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
