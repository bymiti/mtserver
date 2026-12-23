package runtime

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
)

// Room list page sizes.
const (
	DefaultListLimit = 50
	MaxListLimit     = 100
)

// createSpec is what a new room is created with: the options its game
// gets and the core's settings.
type createSpec struct {
	options  any
	settings roomSettings
	join     any // the body its creator joins with
	// creation counts the room towards the room limits until its creator
	// has joined; startCreate sets it.
	creation *creation
}

// Which limit refused a room creation, in the details of the rate_limited
// error.
const (
	refusedMaxRooms           = "max_rooms"
	refusedMaxRoomsPerSession = "max_rooms_per_session"
)

// creation is a room creation under way. It holds a place under the room
// limits until its creator is in the room, or the creation has failed.
type creation struct {
	session string
	wasm    bool
	opened  bool // the room opened, and its loop ends the creation
}

// reserveLocked takes a place under the room limits for a room that session
// creates in g, or says which limit leaves none. The caller holds createMu.
func (rt *Runtime) reserveLocked(g *game, session string) (*creation, *protocol.ErrorBody) {
	g.mu.Lock()
	c := &creation{session: session, wasm: g.current != nil && g.current.spec.isWASM()}
	g.mu.Unlock()

	var rooms, wasmRooms, sessionRooms int
	for o := range rt.creations {
		rooms++
		if o.wasm {
			wasmRooms++
		}
		if o.session == session {
			sessionRooms++
		}
	}
	// A room whose creation has not ended counts as that creation, so it
	// counts once, whether or not its creator is in it yet. No one but the
	// creator can be in it before then.
	pending := func(r *room) bool {
		if r.creator == nil {
			return false
		}
		_, ok := rt.creations[r.creator.creation]
		return ok
	}
	for _, hosted := range rt.games {
		hosted.mu.Lock()
		for _, r := range hosted.rooms {
			if pending(r) {
				continue
			}
			rooms++
			if r.v.spec.isWASM() {
				wasmRooms++
			}
		}
		hosted.mu.Unlock()
	}
	refuse := func(reason, text string) (*creation, *protocol.ErrorBody) {
		return nil, &protocol.ErrorBody{Code: protocol.CodeRateLimited, Text: text, Details: map[string]any{"reason": reason}}
	}
	if rooms >= rt.cfg.MaxRooms || c.wasm && wasmRooms >= rt.cfg.MaxWASMRooms {
		return refuse(refusedMaxRooms, "the server has too many rooms open")
	}
	for _, r := range rt.roomsOf(session) {
		if !pending(r) {
			sessionRooms++
		}
	}
	if sessionRooms >= rt.cfg.MaxRoomsPerSession {
		return refuse(refusedMaxRoomsPerSession, "the session is in too many rooms")
	}
	rt.creations[c] = struct{}{}
	return c, nil
}

// endCreation gives up the place c holds under the room limits.
func (rt *Runtime) endCreation(c *creation) {
	rt.createMu.Lock()
	delete(rt.creations, c)
	rt.createMu.Unlock()
}

// startCreate creates a room for the client that sent e, unless the game
// is shutting down or a limit on rooms is reached.
func (g *game) startCreate(e bus.Envelope, c createSpec) {
	session, ok := e.From.SessionID()
	if !ok {
		return
	}
	g.rt.createMu.Lock()
	cr, eb := g.rt.reserveLocked(g, session)
	g.rt.createMu.Unlock()
	if eb != nil {
		g.rt.replyError(e, *eb)
		return
	}
	c.creation = cr
	g.mu.Lock()
	closing, busy := g.closing, g.creating >= g.rt.cfg.RoomBuffer
	if !closing && !busy {
		g.creating++
		g.work.Add(1)
	}
	g.mu.Unlock()
	if closing || busy {
		g.rt.endCreation(cr)
	}
	switch {
	case closing:
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game is shutting down"})
		return
	case busy:
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeRateLimited, Text: "too many rooms are being created"})
		return
	}
	go func() {
		defer func() {
			g.mu.Lock()
			g.creating--
			g.mu.Unlock()
			g.work.Done()
		}()
		g.createRoom(e, c)
		if !cr.opened {
			g.rt.endCreation(cr)
		}
	}()
}

// listRooms answers a room list request: the game's rooms whose variables
// match the filters, in ascending ID order, after the room ID after, at
// most limit of them.
func (g *game) listRooms(e bus.Envelope) {
	a := contract.ReadArgs(e.Message.Body)
	after, _ := a.OptUint("after")
	limit, hasLimit := a.OptUint("limit")
	filters, err := parseFilters(a.Any("filters"))
	switch {
	case a.Err != nil:
		err = a.Err
	case err == nil && hasLimit && (limit == 0 || limit > MaxListLimit):
		err = fmt.Errorf(`"limit" is not between 1 and %d`, MaxListLimit)
	}
	if err != nil {
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: err.Error()})
		return
	}
	if !hasLimit {
		limit = DefaultListLimit
	}
	rooms := []any{}
	for _, r := range g.sortedRooms() {
		if uint64(len(rooms)) == limit {
			break
		}
		if r.id <= after {
			continue
		}
		s := r.summary()
		if vars, _ := s["vars"].(map[string]any); matches(vars, filters) {
			rooms = append(rooms, s)
		}
	}
	g.rt.reply(e, map[string]any{"rooms": rooms})
}

// startQuickJoin reads a quick join request and starts it.
func (g *game) startQuickJoin(e bus.Envelope) {
	session, ok := e.From.SessionID()
	if !ok {
		return
	}
	a := contract.ReadArgs(e.Message.Body)
	filtersArg, createArg, join := a.Any("filters"), a.Any("create"), a.Any(contract.QuickJoinBody)
	if a.Err != nil {
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: a.Err.Error()})
		return
	}
	qj := quickJoin{e: e, session: session, body: join}
	var err error
	if qj.filters, err = parseFilters(filtersArg); err == nil && createArg != nil {
		qj.create, err = quickCreate(createArg, qj.filters)
	}
	if err != nil {
		g.rt.replyError(e, protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: err.Error()})
		return
	}
	g.quickJoin(qj)
}

// quickCreate reads the room.create body a quick join creates a room with
// when no room matches. The filters' values become its variables, so the
// new room matches them.
func quickCreate(body any, filters map[string]any) (*createSpec, error) {
	options, settings, err := parseCreate(body)
	if err != nil {
		return nil, err
	}
	set := maps.Clone(filters)
	maps.DeleteFunc(set, func(_ string, v any) bool { return v == nil })
	if len(set) > 0 {
		if settings.vars, _, err = applyVars(settings.vars, set); err != nil {
			return nil, err
		}
	}
	return &createSpec{options: options, settings: settings}, nil
}

// quickJoin hands ev to the open matching room with the most players that
// it has not tried, the lowest ID first among equals. With none left, it
// creates a room when ev says how, or answers not_found.
func (g *game) quickJoin(ev quickJoin) {
	for {
		r := g.pickRoom(ev)
		if r == nil {
			break
		}
		err := r.offer(ev)
		if err == nil {
			return
		}
		if errors.Is(err, errRoomBusy) {
			g.rt.replyError(ev.e, protocol.ErrorBody{Code: protocol.CodeRateLimited, Text: err.Error()})
			return
		}
		ev.tried = append(ev.tried, r.id)
	}
	if ev.create == nil {
		g.rt.replyError(ev.e, protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "no open room matches"})
		return
	}
	c := *ev.create
	c.join = ev.body
	g.startCreate(ev.e, c)
}

// pickRoom returns the room a quick join tries next, or nil.
func (g *game) pickRoom(ev quickJoin) *room {
	var best *room
	bestPlayers := -1
	g.mu.Lock()
	current := g.current
	g.mu.Unlock()
	for _, r := range g.sortedRooms() {
		// A room on a draining version takes no quick joins, so the
		// version can drain.
		if r.v != current || slices.Contains(ev.tried, r.id) || !r.openTo(ev.session, ev.filters) {
			continue
		}
		if n := r.players(); n > bestPlayers {
			best, bestPlayers = r, n
		}
	}
	return best
}

// sortedRooms returns the game's rooms in ascending ID order.
func (g *game) sortedRooms() []*room {
	g.mu.Lock()
	rooms := g.roomsLocked()
	g.mu.Unlock()
	slices.SortFunc(rooms, func(a, b *room) int { return cmp.Compare(a.id, b.id) })
	return rooms
}

// players returns how many players are in the room.
func (r *room) players() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.members)
}
