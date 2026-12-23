package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/registry"
)

// maxFreezeRounds bounds how many times a freezing room waits for the
// game to catch up with the events it sends it.
const maxFreezeRounds = 3

// Handover is what a runtime passes to the runtime of a core that takes
// over from it: each game's loaded versions, the rooms of its game
// processes, which keep running, and what the lobby keeps about each
// session. WASM rooms live inside the core, so they close instead.
type Handover struct {
	games []gameState
	users map[string]*user
	log   *slog.Logger // for Value; nil means slog.Default
}

// gameState is one game in a handover.
type gameState struct {
	id       uint64
	name     string
	current  uint64 // the current version's number; 0 when none
	lastN    uint64
	versions []versionState
	rooms    []roomState
	lost     []lostRoom
}

// lostRoom is a room that could not be handed over: the next core only
// tells its players that it closed.
type lostRoom struct {
	id      uint64
	members []string
}

// versionState is one loaded version in a handover.
type versionState struct {
	n        uint64
	spec     Spec
	pid      int // the game process the old core started, or 0
	draining bool
}

// timerState is a room timer in a handover.
type timerState struct {
	id      uint64
	name    string
	remains time.Duration
}

// roomState is a game process's room in a handover.
type roomState struct {
	id        uint64
	version   uint64
	members   []string // in the order they joined; the first is the owner
	settings  roomSettings
	timers    []timerState
	lastTimer uint64
	ticks     uint64
	waiting   []any // one-way messages for the next tick
}

// Freeze stops the runtime for a core that takes over and returns what
// that core needs to carry on. Call it while Run runs, once the gateway
// takes no more client messages. Each room first handles what clients
// already sent it, answering through their sessions, which still deliver.
// Rooms of game processes then stop without the game being told; the
// processes are detached and keep running. WASM rooms close. Run returns
// when its context ends, as usual, but leaves the game processes running.
//
// ctx bounds how long the games have for this. Once a game leaves a call
// about a room unanswered, or ctx ends, the room closes with reason
// game_lost; a game process that does not take the detach either is
// stopped, and the next core starts it afresh. Games freeze side by side,
// so one that hangs takes no time from the others.
func (rt *Runtime) Freeze(ctx context.Context) *Handover {
	defer context.AfterFunc(ctx, func() {
		for _, g := range rt.games {
			g.cancelCalls()
		}
	})()
	for _, g := range rt.games {
		g.stopBus()
	}
	rt.stopServer()
	h := &Handover{games: make([]gameState, len(rt.games)), users: make(map[string]*user), log: rt.cfg.Logger}
	var wg sync.WaitGroup
	for i, g := range rt.games {
		wg.Go(func() { h.games[i] = g.freeze() })
	}
	wg.Wait()
	rt.mu.Lock()
	for id, u := range rt.users {
		h.users[id] = &user{vars: u.vars, admin: u.admin}
	}
	rt.mu.Unlock()
	return h
}

// freeze stops the game's rooms and versions for a handover.
func (g *game) freeze() gameState {
	g.mu.Lock()
	for _, v := range g.versions {
		// A version still loading is not handed over: it stops, and
		// LoadVersion reports that it did not load.
		v.handover = !v.loading
	}
	// A draining version that loses its last room below unloads by itself,
	// but its game process keeps running, so the next core has to hear of
	// it.
	versions := slices.Clone(g.versions)
	rooms := g.roomsLocked()
	g.mu.Unlock()
	states := make([]chan roomState, len(rooms))
	for i, r := range rooms {
		if r.v.spec.isWASM() {
			r.requestClose(contract.ReasonShutdown)
			continue
		}
		states[i] = make(chan roomState, 1)
		r.events.push(closeRoom{freeze: states[i]})
	}
	gs := gameState{id: g.id, name: g.name}
	for i, r := range rooms {
		<-r.done
		select {
		case st := <-states[i]:
			gs.rooms = append(gs.rooms, st)
		default: // a WASM room, or one that closed instead
		}
	}
	g.work.Wait()

	g.mu.Lock()
	if g.current != nil {
		gs.current = g.current.n
	}
	gs.lastN = g.lastN
	g.mu.Unlock()
	var wg sync.WaitGroup
	for _, v := range versions {
		wg.Go(v.stop) // a game process detaches and keeps running
	}
	wg.Wait()
	for _, v := range versions {
		g.mu.Lock()
		if v.loading {
			g.mu.Unlock()
			continue
		}
		vs := versionState{n: v.n, spec: v.spec, draining: v.draining}
		if v.proc != nil {
			vs.pid = v.proc.pid()
		}
		g.mu.Unlock()
		gs.versions = append(gs.versions, vs)
	}
	return gs
}

// freeze stops the room for a handover and sends its state on out. It
// first handles what clients already sent and the events already queued;
// a room they close closes as usual, and out gets nothing. So does a
// room whose game leaves a call unanswered: it closes as lost, and the game
// is asked nothing more, as each further call could take as long again.
func (r *room) freeze(out chan<- roomState, batch *tickBatch, ticks uint64) {
	r.sub.Close()
	r.silent = false
	var closing *closeRoom
	take := func(c *closeRoom) {
		if c != nil && c.freeze == nil && (closing == nil || c.lost) {
			closing = c
		}
	}
	for e := range r.sub.C() {
		if !r.silent {
			take(r.client(e, batch))
		} else if e.Message.Kind == protocol.KindRequest {
			r.g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: silentText})
		}
	}
	// One-way events get no answer, so a sync tells when the game has
	// handled them and what they made it send has arrived. Timers that
	// fire meanwhile queue more events; one that fires after the last
	// round is still pending below and fires on the next core.
rounds:
	for range maxFreezeRounds {
		for evs := r.events.take(); len(evs) > 0; evs = r.events.take() {
			for i, ev := range evs {
				if r.silent {
					// finish passes on the quick joins among the rest.
					for _, ev := range evs[i:] {
						r.events.push(ev)
					}
					break rounds
				}
				take(r.event(ev))
			}
		}
		if closing != nil || r.silent {
			break
		}
		if _, err := r.call(contract.RoomSync, nil); err != nil {
			r.g.log.Warn("game did not sync the room before the handover", "room", r.id, "err", err)
		}
		if r.events.len() == 0 {
			break
		}
	}
	if r.silent {
		closing = &closeRoom{reason: contract.ReasonGameLost, lost: true}
	}
	if closing != nil {
		r.finish(*closing)
		return
	}

	now := time.Now()
	r.mu.Lock()
	r.closed = true
	st := roomState{
		id: r.id, version: r.v.n, members: slices.Clone(r.order), settings: r.settings,
		lastTimer: r.lastTimer, ticks: ticks, waiting: batch.take(),
	}
	for id, t := range r.timers {
		t.t.Stop()
		st.timers = append(st.timers, timerState{id: id, name: t.name, remains: max(t.at.Sub(now), 0)})
	}
	clear(r.timers)
	r.mu.Unlock()
	slices.SortFunc(st.timers, func(a, b timerState) int { return cmp.Compare(a.id, b.id) })

	// The room stays in the room directory for the next core.
	g := r.g
	g.mu.Lock()
	if g.rooms[r.id] == r {
		delete(g.rooms, r.id)
	}
	g.mu.Unlock()
	// A quick join that came after the last round still wants an answer. No
	// more come now that the room refuses them.
	for _, ev := range r.events.take() {
		if qj, ok := ev.(quickJoin); ok {
			qj.tried = append(qj.tried, r.id)
			g.quickJoin(qj)
		}
	}
	g.log.Debug("room frozen for a handover", "room", r.id)
	out <- st
}

// CheckHandover reports whether a runtime for the games in specs can
// adopt h: a game in both must have the same name. A core checks it
// before it confirms a handover, as it can no longer refuse once the old
// core has stopped.
func CheckHandover(specs []Spec, h *Handover) error {
	for _, gs := range h.games {
		for _, s := range specs {
			if s.ID == gs.id && s.Name != gs.name {
				return fmt.Errorf("runtime: game %d is %q here and %q in the handover", gs.id, s.Name, gs.name)
			}
		}
	}
	return nil
}

// Adopt takes over from the core whose runtime froze h. Call it after New
// and before Run, once the gateway holds the sessions that core saved, so
// what the rooms send their players reaches them. The games and versions
// in h replace the configured ones of the same ID. Adopt reconnects to
// each game process in h and attaches to its rooms, which carry on with
// their players, settings, variables and timers. A room whose game is
// gone closes with reason game_lost. WASM versions load again when Run
// starts. Games are adopted side by side, so one that does not answer does
// not use up the time the others keep their rooms.
func (rt *Runtime) Adopt(ctx context.Context, h *Handover) error {
	rt.mu.Lock()
	for id, u := range h.users {
		if rt.sessionLive(id) {
			rt.users[id] = &user{vars: u.vars, admin: u.admin}
		}
	}
	rt.mu.Unlock()
	games := make([]*game, len(h.games))
	for i, gs := range h.games {
		g := rt.game(gs.id)
		if g == nil {
			spec := Spec{ID: gs.id, Name: gs.name}
			var err error
			if g, err = newGame(rt, spec); err != nil {
				return err
			}
			rt.games = append(rt.games, g)
		} else if g.name != gs.name {
			return fmt.Errorf("runtime: game %d is %q here and %q in the handover", gs.id, g.name, gs.name)
		}
		games[i] = g
	}
	var wg sync.WaitGroup
	for i, g := range games {
		wg.Go(func() { g.adopt(ctx, h.games[i]) })
	}
	wg.Wait()
	return nil
}

// adopt replaces the game's versions, which have not started, with those
// of gs, and restores its rooms.
func (g *game) adopt(ctx context.Context, gs gameState) {
	byVersion := make(map[uint64][]roomState)
	for _, r := range gs.rooms {
		byVersion[r.version] = append(byVersion[r.version], r)
	}
	g.mu.Lock()
	g.versions, g.current = nil, nil
	g.lastN = max(g.lastN, gs.lastN)
	g.mu.Unlock()
	for _, vs := range gs.versions {
		rooms := byVersion[vs.n]
		v := newVersion(g, vs.n, vs.spec)
		if vs.spec.isWASM() {
			if vs.draining {
				continue // its rooms closed with the old core
			}
		} else if !g.reattach(ctx, v, vs, rooms) && vs.draining {
			continue
		}
		g.mu.Lock()
		v.draining = vs.draining
		g.versions = append(g.versions, v)
		if vs.n == gs.current {
			g.current = v
		}
		g.mu.Unlock()
		delete(byVersion, vs.n)
	}
	g.mu.Lock()
	if g.current == nil && len(g.versions) > 0 {
		g.current = g.versions[len(g.versions)-1]
		g.current.draining = false
	}
	g.mu.Unlock()
	for _, rooms := range byVersion {
		for _, st := range rooms {
			g.loseState(st)
		}
	}
	for _, l := range gs.lost {
		g.loseState(roomState{id: l.id, members: l.members})
	}
}

// reattach reconnects to the game process of version v and restores the
// rooms the game still holds, losing the rest. It reports whether the
// version kept any room, or connected at all when it is not draining.
func (g *game) reattach(ctx context.Context, v *version, vs versionState, rooms []roomState) bool {
	var proc *process
	if vs.pid != 0 {
		p, err := adoptProcess(vs.pid)
		if err != nil {
			v.log.Warn("game process from the old core is gone", "err", err)
		} else {
			proc = p
		}
	}
	fail := func(err error) bool {
		v.log.Warn("game not reachable after the handover; its rooms are lost", "err", err)
		if proc != nil {
			proc.stop(v.cfg().StopTimeout)
		}
		for _, st := range rooms {
			g.loseState(st)
		}
		return false
	}
	if vs.spec.spawned() && proc == nil {
		return fail(errors.New("the game process is gone"))
	}
	conn, readDone, err := v.connect(ctx, nil)
	if err != nil {
		return fail(err)
	}
	ids := make([]any, len(rooms))
	for i, st := range rooms {
		ids[i] = st.id
	}
	cctx, cancel := context.WithTimeout(ctx, v.cfg().CallTimeout)
	body, err := conn.call(cctx, protocol.Target{}, contract.Attach, map[string]any{"rooms": ids})
	cancel()
	kept := make(map[uint64]bool)
	if err == nil {
		if list, ok := contract.ReadArgs(body).Any("rooms").([]any); ok {
			for _, id := range list {
				if n, ok := id.(uint64); ok {
					kept[n] = true
				}
			}
		}
	} else {
		v.log.Warn("game did not attach its rooms", "err", err)
	}
	if vs.draining && len(kept) == 0 {
		conn.close()
		<-readDone
		if proc != nil {
			proc.stop(v.cfg().StopTimeout)
		}
		for _, st := range rooms {
			g.loseState(st)
		}
		return false
	}
	g.mu.Lock()
	v.conn, v.proc = conn, proc
	g.mu.Unlock()
	v.adopted = &adoption{conn: conn, readDone: readDone, proc: proc}
	v.markReady()
	v.log.Info("game reattached after a handover", "rooms", len(kept))
	for _, st := range rooms {
		if kept[st.id] {
			g.restoreRoom(v, conn, st)
		} else {
			g.loseState(st)
		}
	}
	return true
}

// restoreRoom starts the loop of a room taken over from another core.
func (g *game) restoreRoom(v *version, conn *gameConn, st roomState) {
	sub, err := g.rt.cfg.Bus.Subscribe(bus.Room(st.id), g.rt.cfg.RoomBuffer)
	if err != nil {
		g.log.Error("room address", "room", st.id, "err", err)
		g.loseState(st)
		return
	}
	g.mu.Lock()
	info := v.info
	g.mu.Unlock()
	r := newRoom(g, v, conn, info, st.id, sub, st.settings)
	r.order = st.members
	for _, m := range st.members {
		r.members[m] = struct{}{}
	}
	r.lastTimer, r.ticks, r.waiting = st.lastTimer, st.ticks, st.waiting
	r.mu.Lock()
	for _, t := range st.timers {
		r.startTimerLocked(t.id, t.name, t.remains)
	}
	r.mu.Unlock()
	g.mu.Lock()
	g.rooms[st.id] = r
	v.refs++
	g.work.Add(1)
	g.mu.Unlock()
	g.rt.cfg.Registry.Add(registry.Room{ID: st.id, Game: g.name, Version: info.version, Location: v.location()})
	g.rt.cfg.Registry.SetPlayers(st.id, len(st.members))
	// A session that ended while the old core froze, or that this core
	// did not take back, left no one to take its player out. The room is
	// registered first, so a session that ends from here on is taken out
	// by SessionEnded instead; leaving twice is harmless.
	for _, m := range st.members {
		if !g.rt.sessionLive(m) {
			r.events.push(playerGone{session: m})
		}
	}
	go func() {
		defer g.work.Done()
		r.run()
	}()
}

// loseState tells the players of a room that could not be taken over
// that it closed, and forgets it.
func (g *game) loseState(st roomState) {
	g.log.Warn("room lost in the handover", "room", st.id)
	g.rt.cfg.Registry.Remove(st.id)
	m := protocol.Message{Kind: protocol.KindMessage, Name: contract.ClientRoomClosed,
		Body: map[string]any{"reason": contract.ReasonGameLost}}
	for _, p := range st.members {
		ctx, cancel := context.WithTimeout(context.Background(), deliverTimeout)
		if err := g.rt.router.ToClient(ctx, bus.Room(st.id), p, m); err != nil {
			g.log.Debug("room closed not delivered", "room", st.id, "player", p, "err", err)
		}
		cancel()
	}
}
