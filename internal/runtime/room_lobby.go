package runtime

import (
	"crypto/subtle"
	"maps"
	"slices"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/pkg/wire"
)

// Events of the lobby that a room's loop handles.
type (
	// quickJoin joins a client that asked its game for any open room
	// matching filters. A room that cannot take it passes it on to the
	// game, which tries the rooms not in tried and then creates one when
	// create is set.
	quickJoin struct {
		e       bus.Envelope
		session string
		filters map[string]any
		body    any // what the client joins with
		create  *createSpec
		tried   []uint64
	}
	// userVarsChanged tells the room's other players that player's user
	// variables changed.
	userVarsChanged struct {
		player string
		change map[string]any
	}
)

// Why a join is refused, in the details of the forbidden error.
const (
	refusedFull     = "full"
	refusedPassword = "password"
)

// core handles a client request or message whose name is the core's.
func (r *room) core(e bus.Envelope, session string, member bool) *closeRoom {
	m := e.Message
	rt := r.g.rt
	forbidden := func(text string) {
		rt.answerError(e, protocol.ErrorBody{Code: protocol.CodeForbidden, Text: text})
	}
	answer := func(body any) {
		if m.Kind == protocol.KindRequest {
			rt.reply(e, body)
		}
	}
	switch m.Name {
	case contract.ClientJoinRoom:
		if m.Kind != protocol.KindRequest {
			return nil
		}
		if member {
			forbidden("already in the room")
			return nil
		}
		password, _ := contract.ReadArgs(m.Body).OptStr(contract.JoinPassword)
		if eb := r.refusal(&password); eb != nil {
			rt.replyError(e, *eb)
			return nil
		}
		joined, eb := r.join(session, joinBody(m.Body))
		if eb != nil {
			rt.replyError(e, *eb)
			return nil
		}
		rt.reply(e, joined)
		return nil
	case contract.ClientLeaveRoom:
		if !member {
			forbidden("not in the room")
			return nil
		}
		empty := r.leave(session)
		answer(nil)
		if empty {
			return &closeRoom{reason: contract.ReasonEmpty}
		}
		return nil
	case contract.ClientRoomInfo, contract.ClientSetRoomVars, contract.ClientRoomSettings, contract.ClientRoomMessage:
	default:
		rt.answerError(e, protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "no room request " + m.Name})
		return nil
	}
	if !member {
		forbidden("not in the room")
		return nil
	}
	switch m.Name {
	case contract.ClientRoomInfo:
		answer(r.info())
	case contract.ClientRoomMessage:
		if err := checkRelay(m.Body); err != nil {
			rt.answerError(e, protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: err.Error()})
			return nil
		}
		r.broadcast(contract.ClientRoomMessage, map[string]any{"player": session, "body": m.Body}, nil)
		answer(nil)
	case contract.ClientSetRoomVars, contract.ClientRoomSettings:
		if r.owner() != session {
			forbidden("only the room's owner may change it")
			return nil
		}
		var err error
		if m.Name == contract.ClientSetRoomVars {
			err = r.setVars(contract.ReadArgs(m.Body).Any("vars"), session)
		} else {
			err = r.changeSettings(m.Body)
		}
		if err != nil {
			rt.answerError(e, protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: err.Error()})
			return nil
		}
		answer(nil)
	}
	return nil
}

// joinBody returns what the game gets of a room.join body: all of it but
// the password, which is the core's. The body itself stays unchanged.
func joinBody(body any) any {
	m, ok := body.(map[string]any)
	if !ok {
		return body
	}
	if _, ok := m[contract.JoinPassword]; !ok {
		return body
	}
	m = maps.Clone(m)
	delete(m, contract.JoinPassword)
	return m
}

// refusal says why a client cannot join now, or nil when it can. A nil
// password skips the password check, for a quick join, which never picks a
// room with one.
func (r *room) refusal(password *string) *protocol.ErrorBody {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.settings
	if password != nil && s.password != "" &&
		subtle.ConstantTimeCompare([]byte(*password), []byte(s.password)) != 1 {
		return &protocol.ErrorBody{Code: protocol.CodeForbidden, Text: "wrong password",
			Details: map[string]any{"reason": refusedPassword}}
	}
	if s.capacity > 0 && uint64(len(r.members)) >= s.capacity {
		return &protocol.ErrorBody{Code: protocol.CodeForbidden, Text: "the room is full",
			Details: map[string]any{"reason": refusedFull}}
	}
	return nil
}

// quickJoin joins the player of ev when the room is still open to it and
// matches its filters. Otherwise, or when the game refuses the player, the
// game tries another room.
func (r *room) quickJoin(ev quickJoin) {
	if !r.openTo(ev.session, ev.filters) {
		ev.tried = append(ev.tried, r.id)
		r.g.quickJoin(ev)
		return
	}
	joined, eb := r.join(ev.session, ev.body)
	if eb != nil {
		if eb.Code == protocol.CodeForbidden {
			ev.tried = append(ev.tried, r.id)
			r.g.quickJoin(ev)
			return
		}
		r.g.rt.replyError(ev.e, *eb)
		return
	}
	r.g.rt.reply(ev.e, map[string]any{"room": r.id, "joined": joined})
}

// openTo reports whether a quick join may put session's player in the
// room: it has no password, a free place and matching variables, and the
// player is not in it yet.
func (r *room) openTo(session string, filters map[string]any) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, member := r.members[session]
	s := r.settings
	return !r.closed && !member && s.password == "" &&
		(s.capacity == 0 || uint64(len(r.members)) < s.capacity) && matches(s.vars, filters)
}

// owner returns the room's owner: the player in it longest.
func (r *room) owner() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ownerLocked()
}

func (r *room) ownerLocked() string {
	if len(r.order) == 0 {
		return ""
	}
	return r.order[0]
}

// setVars applies a change to the room's variables and tells its players.
// by is the player who changed them, or empty for the game.
func (r *room) setVars(change any, by string) error {
	r.mu.Lock()
	next, cm, err := applyVars(r.settings.vars, change)
	if err == nil {
		r.settings.vars = next
	}
	r.mu.Unlock()
	if err != nil {
		return err
	}
	body := map[string]any{"vars": cm}
	if by != "" {
		body["player"] = by
	}
	r.broadcast(contract.ClientRoomVarsChanged, body, nil)
	return nil
}

// changeSettings changes the room's capacity, password or both. A capacity
// of 0 removes the limit and an empty password removes the password. A
// capacity below the players in the room lets no one else in until enough
// have left.
func (r *room) changeSettings(body any) error {
	a := contract.ReadArgs(body)
	capacity, setCapacity := a.OptUint("capacity")
	password, setPassword := a.OptStr("password")
	if a.Err != nil {
		return a.Err
	}
	if setPassword {
		if err := checkPassword(password); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if setCapacity {
		r.settings.capacity = capacity
	}
	if setPassword {
		r.settings.password = password
	}
	return nil
}

// summary describes the room in a room list.
func (r *room) summary() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return map[string]any{
		"room":     r.id,
		"players":  uint64(len(r.members)),
		"capacity": r.settings.capacity,
		"locked":   r.settings.password != "",
		"owner":    r.ownerLocked(),
		"vars":     varsValue(r.settings.vars),
	}
}

// Most user variables one room.info reply carries: as much as 256 full
// sets. A client accepts 1 MiB in one message by default, and one encoded
// value holds at most wire.MaxValues values. Half of each is left for the
// members themselves, so the reply still fits with over 10 000 of them.
const (
	maxInfoVarsBytes  = 256 * MaxVarsBytes
	maxInfoVarsValues = 256 * MaxVarsValues
)

// info describes the room to one of its players: its summary, its game
// and, under members, each player in the order they joined, with its user
// variables. Once those no longer fit in one reply, the players left come
// without them, and vars_omitted says so.
func (r *room) info() map[string]any {
	out := r.summary()
	r.mu.Lock()
	order := slices.Clone(r.order)
	r.mu.Unlock()
	players := make([]any, len(order))
	bytesLeft, valuesLeft := maxInfoVarsBytes, maxInfoVarsValues
	omitted := false
	var buf []byte
	for i, p := range order {
		member := map[string]any{"player": p}
		players[i] = member
		if omitted {
			continue
		}
		vars := varsValue(r.g.rt.userVars(p))
		var err error
		buf, err = wire.AppendValue(buf[:0], vars)
		bytesLeft -= len(buf)
		valuesLeft -= countValues(vars)
		if err != nil || bytesLeft < 0 || valuesLeft < 0 {
			omitted = true
			continue
		}
		member["vars"] = vars
	}
	if omitted {
		out["vars_omitted"] = true
	}
	out["game"] = r.g.id
	out["members"] = players
	return out
}

// varsValue returns a variable set as a value, an empty map when unset.
func varsValue(vars map[string]any) map[string]any {
	if vars == nil {
		return map[string]any{}
	}
	return vars
}
