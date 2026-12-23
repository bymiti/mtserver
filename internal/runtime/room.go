package runtime

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
)

// Events a room's loop handles besides client messages.
type (
	// creatorJoin joins the client that created the room.
	creatorJoin struct {
		e       bus.Envelope
		session string
		body    any // what it joins with
		// creation holds the room's place under the room limits until the
		// creator has joined or was refused.
		creation *creation
	}
	// playerGone removes the player of an ended session.
	playerGone struct{ session string }
	// timerFired delivers a timer the game set.
	timerFired struct {
		id   uint64
		name string
	}
	// closeRoom closes the room, telling the game unless its link is
	// lost. With freeze set it stops the room for a core that takes over
	// instead, and sends what that core needs on freeze, which has room for
	// it. A room that closes sends nothing.
	closeRoom struct {
		reason string
		lost   bool
		freeze chan<- roomState
	}
)

// roomTimer is a timer the game set.
type roomTimer struct {
	t    *time.Timer
	name string
	at   time.Time // when it fires
}

// room is one room of a game. Its loop handles client messages and events
// one at a time; the game's host calls read its members and timers under
// mu, from the game connection's reader or, in a WASM room, from the loop
// while the instance handles an event.
type room struct {
	g      *game
	v      *version // the game version the room runs on
	id     uint64
	link   link
	tick   time.Duration
	sub    bus.Subscription
	events *queue[any]
	done   chan struct{} // closed once the loop has returned
	// release, when set, frees the room's link once the game has closed the
	// room.
	release func()
	// creator joins first, before the loop takes anything else, so the
	// creator is the room's first player and owner.
	creator *creatorJoin

	mu      sync.Mutex
	members map[string]struct{}
	// order lists the members by when they joined. The first is the
	// room's owner, so ownership passes on when the owner leaves.
	order     []string
	settings  roomSettings
	timers    map[uint64]*roomTimer
	lastTimer uint64
	closed    bool

	// Where a room taken over from another core carries on: its last
	// tick and the one-way messages waiting for the next one.
	ticks   uint64
	waiting []any

	// silent means the game left a call unanswered, in time or before a
	// freeze ran out of time. Only the loop uses it.
	silent bool
}

func newRoom(g *game, v *version, lnk link, info gameInfo, id uint64, sub bus.Subscription, settings roomSettings) *room {
	return &room{
		g:        g,
		v:        v,
		id:       id,
		link:     lnk,
		tick:     info.tick,
		sub:      sub,
		events:   newQueue[any](),
		done:     make(chan struct{}),
		members:  make(map[string]struct{}),
		settings: settings,
		timers:   make(map[uint64]*roomTimer),
	}
}

// Why a room refuses an event offered to it.
var (
	errRoomClosed = errors.New("the room closed")
	errRoomBusy   = errors.New("the room has too many events waiting")
)

// offer queues ev, an event a client caused, for the loop. It fails with
// errRoomClosed once the room has closed, and with errRoomBusy while
// RoomBuffer events already wait, so clients cannot grow the queue without
// bound. The core's own events always queue. An event offered before the room closes is either
// handled or answered by finish.
func (r *room) offer(ev any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return errRoomClosed
	}
	if !r.events.pushBelow(ev, r.g.rt.cfg.RoomBuffer) {
		return errRoomBusy
	}
	return nil
}

// busy reports whether offer would refuse an event for having too many
// waiting.
func (r *room) busy() bool { return r.events.len() >= r.g.rt.cfg.RoomBuffer }

func (r *room) target() protocol.Target { return roomTarget(r.id) }
func (r *room) address() bus.Address    { return bus.Room(r.id) }

// requestClose asks the loop to close the room, telling the game.
func (r *room) requestClose(reason string) { r.events.push(closeRoom{reason: reason}) }

// lose asks the loop to close the room because its game is gone.
func (r *room) lose() { r.events.push(closeRoom{reason: contract.ReasonGameLost, lost: true}) }

// run is the room's loop.
func (r *room) run() {
	defer close(r.done)
	if r.creator != nil {
		// A refused creator leaves the room empty; the close goes through
		// the queue, where a lost game still wins over it.
		if c := r.event(*r.creator); c != nil {
			r.events.push(*c)
		}
	}
	var tickC <-chan time.Time
	if r.tick > 0 {
		t := time.NewTicker(r.tick)
		defer t.Stop()
		tickC = t.C
	}
	batch := newTickBatch(r.target())
	for _, m := range r.waiting {
		if entry, ok := m.(map[string]any); ok {
			_ = batch.add(entry)
		}
	}
	ticks := r.ticks
	for {
		var closing, freezing *closeRoom
		select {
		case e := <-r.sub.C():
			closing = r.client(e, batch)
		case <-r.events.signal:
			for _, ev := range r.events.take() {
				// A quick join behind a close tries another room.
				if qj, ok := ev.(quickJoin); ok && closing != nil {
					qj.tried = append(qj.tried, r.id)
					r.g.quickJoin(qj)
					continue
				}
				// A lost game wins over any other reason: the game can no
				// longer be told.
				switch c := r.event(ev); {
				case c == nil:
				case c.freeze != nil:
					freezing = c
				case closing == nil || c.lost:
					closing = c
				}
			}
		case <-tickC:
			ticks++
			m := tickMessage(r.target(), ticks, batch.take())
			if err := r.link.notify(m.Target, m.Name, m.Body); err != nil {
				r.g.log.Debug("tick to game failed", "room", r.id, "err", err)
			}
		}
		// A room that closes as a freeze reaches it has nothing to hand over.
		if closing != nil {
			r.finish(*closing)
			return
		}
		if freezing != nil {
			r.freeze(freezing.freeze, batch, ticks)
			return
		}
	}
}

// client handles one message a client sent to the room.
func (r *room) client(e bus.Envelope, batch *tickBatch) *closeRoom {
	session, ok := e.From.SessionID()
	m := e.Message
	if !ok || (m.Kind != protocol.KindRequest && m.Kind != protocol.KindMessage) {
		return nil
	}
	member := r.isMember(session)
	if strings.HasPrefix(m.Name, contract.RoomPrefix) {
		return r.core(e, session, member)
	}
	if !member {
		r.g.rt.answerError(e, protocol.ErrorBody{Code: protocol.CodeForbidden, Text: "not in the room"})
		return nil
	}
	body := map[string]any{"player": session, "name": m.Name, "body": m.Body}
	switch {
	case m.Kind == protocol.KindMessage && r.tick > 0:
		if eb := batch.add(body); eb != nil {
			r.g.rt.answerError(e, *eb)
		}
	case m.Kind == protocol.KindMessage:
		if err := r.notify(contract.PlayerMessage, body); errors.Is(err, errUnsendable) {
			r.g.rt.answerError(e, r.g.errorFor(err))
		}
	default:
		reply, err := r.call(contract.PlayerMessage, body)
		if err != nil {
			r.g.rt.replyError(e, r.g.errorFor(err))
			return nil
		}
		r.g.rt.reply(e, reply)
	}
	return nil
}

// event handles one event from the queue and returns the close it asks for.
func (r *room) event(ev any) *closeRoom {
	switch ev := ev.(type) {
	case creatorJoin:
		joined, eb := r.join(ev.session, ev.body)
		r.g.rt.endCreation(ev.creation)
		if eb != nil {
			r.g.rt.replyError(ev.e, *eb)
			return &closeRoom{reason: contract.ReasonEmpty}
		}
		r.g.rt.reply(ev.e, map[string]any{"room": r.id, "joined": joined})
	case playerGone:
		if r.isMember(ev.session) && r.leave(ev.session) {
			return &closeRoom{reason: contract.ReasonEmpty}
		}
	case quickJoin:
		r.quickJoin(ev)
	case userVarsChanged:
		r.broadcast(contract.ClientUserVarsChanged,
			map[string]any{"player": ev.player, "vars": ev.change}, []string{ev.player})
	case timerFired:
		r.mu.Lock()
		_, live := r.timers[ev.id]
		delete(r.timers, ev.id)
		r.mu.Unlock()
		if live {
			_ = r.notify(contract.Timer, map[string]any{"timer": ev.id, "name": ev.name})
		}
	case closeRoom:
		return &ev
	}
	return nil
}

// join asks the game to let session's player in, giving it body, what the
// client joins with. The player is a member while the game decides, so what
// the game sends it meanwhile arrives, and stops being one if the game
// refuses.
//
// A session that ended before its join came here is refused. It is checked
// after becoming a member: a session that ends after the check is then a
// member when SessionEnded looks, and leaves through playerGone.
//
// A game that does not answer in time may still let the player in later,
// so it is told that the player left.
func (r *room) join(session string, body any) (any, *protocol.ErrorBody) {
	r.mu.Lock()
	r.members[session] = struct{}{}
	r.order = append(r.order, session)
	r.mu.Unlock()
	if live := r.g.rt.cfg.SessionLive; live != nil && !live(session) {
		r.mu.Lock()
		r.removeLocked(session)
		r.mu.Unlock()
		return nil, &protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "the session has ended"}
	}
	joined, err := r.call(contract.PlayerJoined, map[string]any{"player": session, "body": body})
	r.mu.Lock()
	if err != nil {
		r.removeLocked(session)
	}
	n := len(r.members)
	r.mu.Unlock()
	if err != nil {
		if unanswered(err) {
			_ = r.notify(contract.PlayerLeft, map[string]any{"player": session})
		}
		eb := r.g.errorFor(err)
		return nil, &eb
	}
	r.g.rt.cfg.Registry.SetPlayers(r.id, n)
	return joined, nil
}

// leave removes session's player, tells the game and reports whether the
// room is now empty.
func (r *room) leave(session string) (empty bool) {
	r.mu.Lock()
	r.removeLocked(session)
	n := len(r.members)
	r.mu.Unlock()
	r.g.rt.cfg.Registry.SetPlayers(r.id, n)
	_ = r.notify(contract.PlayerLeft, map[string]any{"player": session})
	return n == 0
}

// removeLocked takes session's player out of the members.
func (r *room) removeLocked(session string) {
	delete(r.members, session)
	if i := slices.Index(r.order, session); i >= 0 {
		r.order = slices.Delete(r.order, i, i+1)
	}
}

func (r *room) isMember(session string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.members[session]
	return ok
}

// call sends the game a request about the room, unless a freeze has run
// out of time. Only the loop calls it.
func (r *room) call(name string, body any) (any, error) {
	ctx, cancel := context.WithTimeout(r.g.callCtx, r.g.rt.cfg.CallTimeout)
	defer cancel()
	var answer any
	err := ctx.Err()
	if err == nil {
		answer, err = r.link.call(ctx, r.target(), name, body)
	}
	if unanswered(err) {
		r.silent = true
	}
	return answer, err
}

// notify sends the game a message about the room. A lost link closes the
// room itself, so only errUnsendable may need handling by the caller.
func (r *room) notify(name string, body any) error {
	err := r.link.notify(r.target(), name, body)
	if err != nil {
		r.g.log.Debug("message to game failed", "room", r.id, "event", name, "err", err)
	}
	return err
}

// send delivers a message from the room to one member, unreliably when
// asked, and reports whether the player is a member.
func (r *room) send(player, name string, body any, unreliable bool) bool {
	if !r.isMember(player) {
		return false
	}
	m := protocol.Message{Kind: protocol.KindMessage, Name: name, Body: body}
	if unreliable {
		r.deliverUnreliable(player, m)
	} else {
		r.deliver(player, m)
	}
	return true
}

// broadcast delivers a message from the room to every member not in except.
func (r *room) broadcast(name string, body any, except []string) {
	for _, p := range r.recipients(except) {
		r.deliver(p, protocol.Message{Kind: protocol.KindMessage, Name: name, Body: body})
	}
}

// broadcastUnreliable is broadcast for a message that may be lost: it
// never waits on a busy player, so a slow client cannot hold up the room.
func (r *room) broadcastUnreliable(name string, body any, except []string) {
	for _, p := range r.recipients(except) {
		r.deliverUnreliable(p, protocol.Message{Kind: protocol.KindMessage, Name: name, Body: body})
	}
}

// recipients returns the members not in except.
func (r *room) recipients(except []string) []string {
	r.mu.Lock()
	players := slices.Sorted(maps.Keys(r.members))
	r.mu.Unlock()
	return slices.DeleteFunc(players, func(p string) bool { return slices.Contains(except, p) })
}

// deliverUnreliable delivers m to session without waiting; the session
// sends it in a datagram when it can, and drops it when it is busy.
func (r *room) deliverUnreliable(session string, m protocol.Message) {
	if err := r.g.rt.router.ToClientUnreliable(r.address(), session, m); err != nil {
		r.g.log.Debug("unreliable message to player not delivered", "room", r.id, "player", session, "err", err)
	}
}

func (r *room) deliver(session string, m protocol.Message) {
	ctx, cancel := context.WithTimeout(context.Background(), deliverTimeout)
	defer cancel()
	if err := r.g.rt.router.ToClient(ctx, r.address(), session, m); err != nil {
		r.g.log.Debug("message to player not delivered", "room", r.id, "player", session, "err", err)
	}
}

// setTimer starts a one-shot timer and returns its ID, or false once the
// room is closing.
func (r *room) setTimer(name string, delay time.Duration) (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, false
	}
	r.lastTimer++
	id := r.lastTimer
	r.startTimerLocked(id, name, delay)
	return id, true
}

// startTimerLocked starts timer id, which fires after delay.
func (r *room) startTimerLocked(id uint64, name string, delay time.Duration) {
	r.timers[id] = &roomTimer{
		t:    time.AfterFunc(delay, func() { r.events.push(timerFired{id: id, name: name}) }),
		name: name,
		at:   time.Now().Add(delay),
	}
}

// cancelTimer stops a timer and reports whether it had not fired yet.
func (r *room) cancelTimer(id uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.timers[id]
	if !ok {
		return false
	}
	delete(r.timers, id)
	t.t.Stop()
	return true
}

// finish closes the room: clients can no longer reach it, the game is told
// unless it is lost, and the remaining players learn that it closed.
func (r *room) finish(c closeRoom) {
	r.sub.Close()
	if !c.lost {
		if _, err := r.call(contract.RoomClosing, map[string]any{"reason": c.reason}); err != nil {
			r.g.log.Warn("game did not close the room cleanly", "room", r.id, "err", err)
		}
	}
	r.mu.Lock()
	r.closed = true
	for _, t := range r.timers {
		t.t.Stop()
	}
	clear(r.timers)
	players := slices.Sorted(maps.Keys(r.members))
	r.mu.Unlock()
	// Another room may open once this one is removed, and telling the
	// players below may take long, so the room's memory is freed first.
	if r.release != nil {
		r.release()
	}
	r.g.removeRoom(r)

	closed := protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "the room closed"}
	for e := range r.sub.C() {
		if e.Message.Kind == protocol.KindRequest {
			r.g.rt.replyError(e, closed)
		}
	}
	for _, ev := range r.events.take() {
		// Another room may still take a quick join's player.
		if qj, ok := ev.(quickJoin); ok {
			qj.tried = append(qj.tried, r.id)
			r.g.quickJoin(qj)
		}
	}
	for _, p := range players {
		r.deliver(p, protocol.Message{Kind: protocol.KindMessage, Name: contract.ClientRoomClosed,
			Body: map[string]any{"reason": c.reason}})
	}
	r.g.log.Info("room closed", "room", r.id, "reason", c.reason)
}

// reply answers client request e with body.
func (rt *Runtime) reply(e bus.Envelope, body any) {
	ctx, cancel := context.WithTimeout(context.Background(), deliverTimeout)
	defer cancel()
	if err := rt.router.Reply(ctx, e, body); err != nil {
		rt.cfg.Logger.Debug("reply not delivered", "to", e.From, "err", err)
	}
}

// replyError answers client request e with an error.
func (rt *Runtime) replyError(e bus.Envelope, eb protocol.ErrorBody) {
	ctx, cancel := context.WithTimeout(context.Background(), deliverTimeout)
	defer cancel()
	if err := rt.router.ReplyErrorBody(ctx, e, eb); err != nil {
		rt.cfg.Logger.Debug("reply not delivered", "to", e.From, "err", err)
	}
}

// answerError answers a client request with an error, or reports the
// failure of a one-way message with an unsolicited error.
func (rt *Runtime) answerError(e bus.Envelope, eb protocol.ErrorBody) {
	if e.Message.Kind == protocol.KindRequest {
		rt.replyError(e, eb)
		return
	}
	session, ok := e.From.SessionID()
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), deliverTimeout)
	defer cancel()
	m := protocol.Message{Kind: protocol.KindError, Body: eb.Body()}
	if err := rt.router.ToClient(ctx, e.To, session, m); err != nil {
		rt.cfg.Logger.Debug("error not delivered", "to", e.From, "err", err)
	}
}
