package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/registry"
)

// maxFreezeRounds bounds how many times a freezing room waits for the
// game to catch up with the events it sends it.
const maxFreezeRounds = 3

// handoverFormat is the format of a Handover's value. A core refuses a
// format it does not know.
const handoverFormat = 1

// Handover is what a runtime passes to the runtime of a core that takes
// over from it: each game's loaded versions, the rooms of its game
// processes, which keep running, and what the lobby keeps about each
// session. WASM rooms live inside the core, so they close instead.
type Handover struct {
	games []gameState
	users map[string]*user
}

// gameState is one game in a handover.
type gameState struct {
	id       uint64
	name     string
	current  uint64 // the current version's number; 0 when none
	lastN    uint64
	versions []versionState
	rooms    []roomState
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
func (rt *Runtime) Freeze() *Handover {
	for _, g := range rt.games {
		g.stopBus()
	}
	rt.stopServer()
	h := &Handover{users: make(map[string]*user)}
	for _, g := range rt.games {
		h.games = append(h.games, g.freeze())
	}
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
		if states[i] == nil {
			continue
		}
		if st, ok := <-states[i]; ok {
			gs.rooms = append(gs.rooms, st)
		}
	}
	g.work.Wait()

	g.mu.Lock()
	versions := slices.Clone(g.versions)
	if g.current != nil {
		gs.current = g.current.n
	}
	gs.lastN = g.lastN
	g.mu.Unlock()
	for _, v := range versions {
		v.stop() // a game process detaches and keeps running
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
// a room they close closes as usual, and out is closed instead.
func (r *room) freeze(out chan<- roomState, batch *tickBatch, ticks uint64) {
	defer close(out)
	r.sub.Close()
	var closing *closeRoom
	take := func(c *closeRoom) {
		if c != nil && c.freeze == nil && (closing == nil || c.lost) {
			closing = c
		}
	}
	for e := range r.sub.C() {
		take(r.client(e, batch))
	}
	// One-way events get no answer, so a sync tells when the game has
	// handled them and what they made it send has arrived. Timers that
	// fire meanwhile queue more events; one that fires after the last
	// round is still pending below and fires on the next core.
	for range maxFreezeRounds {
		for evs := r.events.take(); len(evs) > 0; evs = r.events.take() {
			for _, ev := range evs {
				take(r.event(ev))
			}
		}
		if closing != nil {
			break
		}
		if _, err := r.call(contract.RoomSync, nil); err != nil {
			r.g.log.Warn("game did not sync the room before the handover", "room", r.id, "err", err)
		}
		if r.events.len() == 0 {
			break
		}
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
	r.g.log.Debug("room frozen for a handover", "room", r.id)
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
// starts.
func (rt *Runtime) Adopt(ctx context.Context, h *Handover) error {
	rt.mu.Lock()
	for id, u := range h.users {
		if rt.sessionLive(id) {
			rt.users[id] = &user{vars: u.vars, admin: u.admin}
		}
	}
	rt.mu.Unlock()
	for _, gs := range h.games {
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
		g.adopt(ctx, gs)
	}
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

// Value encodes h in the binary encoding's values.
func (h *Handover) Value() any {
	games := make([]any, 0, len(h.games))
	for _, gs := range h.games {
		versions := make([]any, 0, len(gs.versions))
		for _, vs := range gs.versions {
			versions = append(versions, map[string]any{
				"n": vs.n, "socket": vs.spec.Socket, "command": vs.spec.Command, "args": contract.StringsValue(vs.spec.Args),
				"env": contract.StringsValue(vs.spec.Env), "wasm": vs.spec.WASM, "pid": uint64(vs.pid), "draining": vs.draining,
			})
		}
		rooms := make([]any, 0, len(gs.rooms))
		for _, r := range gs.rooms {
			timers := make([]any, 0, len(r.timers))
			for _, t := range r.timers {
				timers = append(timers, map[string]any{"id": t.id, "name": t.name, "remains_ms": uint64(t.remains.Milliseconds())})
			}
			room := map[string]any{
				"id": r.id, "version": r.version, "members": contract.StringsValue(r.members),
				"capacity": r.settings.capacity, "password": r.settings.password,
				"timers": timers, "last_timer": r.lastTimer, "ticks": r.ticks, "waiting": append([]any{}, r.waiting...),
			}
			if r.settings.vars != nil {
				room["vars"] = r.settings.vars
			}
			rooms = append(rooms, room)
		}
		games = append(games, map[string]any{
			"id": gs.id, "name": gs.name, "current": gs.current, "last": gs.lastN,
			"versions": versions, "rooms": rooms,
		})
	}
	users := make([]any, 0, len(h.users))
	for _, id := range slices.Sorted(maps.Keys(h.users)) {
		u := map[string]any{"session": id, "admin": h.users[id].admin}
		if h.users[id].vars != nil {
			u["vars"] = h.users[id].vars
		}
		users = append(users, u)
	}
	return map[string]any{"format": uint64(handoverFormat), "games": games, "users": users}
}

// HandoverFromValue decodes a handover that Value encoded.
func HandoverFromValue(v any) (*Handover, error) {
	a := contract.ReadArgs(v)
	if format := a.Uint("format"); a.Err == nil && format != handoverFormat {
		return nil, fmt.Errorf("runtime: handover format %d, want %d", format, handoverFormat)
	}
	games, users := list(a, "games"), list(a, "users")
	if a.Err != nil {
		return nil, fmt.Errorf("runtime: handover: %w", a.Err)
	}
	h := &Handover{users: make(map[string]*user)}
	for _, uv := range users {
		u := contract.ReadArgs(uv)
		id, admin, vars := u.Str("session"), u.OptBool("admin"), u.Any("vars")
		if u.Err != nil {
			return nil, fmt.Errorf("runtime: handover user: %w", u.Err)
		}
		vm, _ := vars.(map[string]any)
		h.users[id] = &user{vars: vm, admin: admin}
	}
	for _, gv := range games {
		gs, err := gameStateFrom(gv)
		if err != nil {
			return nil, err
		}
		h.games = append(h.games, gs)
	}
	return h, nil
}

// list reads key as an array.
func list(a *contract.Args, key string) []any {
	v := a.Any(key)
	if a.Err != nil {
		return nil
	}
	l, ok := v.([]any)
	if !ok {
		a.Err = fmt.Errorf("%q is not an array", key)
	}
	return l
}

func gameStateFrom(v any) (gameState, error) {
	a := contract.ReadArgs(v)
	gs := gameState{id: a.Uint("id"), name: a.Str("name"), current: a.Uint("current"), lastN: a.Uint("last")}
	versions, rooms := list(a, "versions"), list(a, "rooms")
	if a.Err != nil {
		return gs, fmt.Errorf("runtime: handover game: %w", a.Err)
	}
	for _, vv := range versions {
		b := contract.ReadArgs(vv)
		vs := versionState{n: b.Uint("n"), pid: int(b.Uint("pid")), draining: b.OptBool("draining")}
		vs.spec = Spec{ID: gs.id, Name: gs.name, Socket: b.Str("socket"), Command: b.Str("command"),
			Args: b.Strings("args"), Env: b.Strings("env"), WASM: b.Str("wasm")}
		if b.Err != nil {
			return gs, fmt.Errorf("runtime: handover version: %w", b.Err)
		}
		gs.versions = append(gs.versions, vs)
	}
	for _, rv := range rooms {
		b := contract.ReadArgs(rv)
		st := roomState{id: b.Uint("id"), version: b.Uint("version"), members: b.Strings("members"),
			lastTimer: b.Uint("last_timer"), ticks: b.Uint("ticks")}
		st.settings.capacity, st.settings.password = b.Uint("capacity"), b.Str("password")
		st.settings.vars, _ = b.Any("vars").(map[string]any)
		timers, waiting := list(b, "timers"), list(b, "waiting")
		if b.Err != nil {
			return gs, fmt.Errorf("runtime: handover room: %w", b.Err)
		}
		st.waiting = waiting
		for _, tv := range timers {
			c := contract.ReadArgs(tv)
			t := timerState{id: c.Uint("id"), name: c.Str("name"), remains: time.Duration(c.Uint("remains_ms")) * time.Millisecond}
			if c.Err != nil {
				return gs, fmt.Errorf("runtime: handover timer: %w", c.Err)
			}
			st.timers = append(st.timers, t)
		}
		gs.rooms = append(gs.rooms, st)
	}
	return gs, nil
}
