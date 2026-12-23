package runtime

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/router"
	"github.com/bymiti/mtserver/pkg/wire"
)

// MinAdminTokenLen is the shortest admin token a runtime accepts.
const MinAdminTokenLen = 16

// MaxRelayBody is the largest encoded body of a message one client sends
// other clients, by user.message or room.message, in bytes.
const MaxRelayBody = 8192

// checkRelay checks that a body one client sends others is at most
// MaxRelayBody bytes and still encodes inside the message that carries it.
func checkRelay(body any) error {
	// The array stands for the map the body travels in, which nests it one
	// level deeper. Its tag and count take two bytes.
	b, err := wire.Marshal([]any{body})
	if err != nil {
		return fmt.Errorf("the message body cannot be sent: %w", err)
	}
	if size := len(b) - 2; size > MaxRelayBody {
		return fmt.Errorf("the message body takes %d bytes, over %d", size, MaxRelayBody)
	}
	return nil
}

// user is what the lobby keeps about one client session.
type user struct {
	// vars are the session's user variables. A change replaces the map,
	// so a map handed out is never changed.
	vars  map[string]any
	admin bool
}

// serveServer answers the requests clients send to the server itself
// until the server's subscription closes. It handles one at a time, so a
// session's changes apply in the order it sent them.
func (rt *Runtime) serveServer() {
	defer close(rt.serverDone)
	for e := range rt.server.C() {
		m := e.Message
		session, ok := e.From.SessionID()
		if !ok || (m.Kind != protocol.KindRequest && m.Kind != protocol.KindMessage) {
			continue
		}
		body, eb := rt.serverRequest(session, m)
		switch {
		case eb != nil:
			rt.answerError(e, *eb)
		case m.Kind == protocol.KindRequest:
			rt.reply(e, body)
		}
	}
}

// serverRequest handles one request or message to the server from session.
func (rt *Runtime) serverRequest(session string, m protocol.Message) (any, *protocol.ErrorBody) {
	fail := func(code protocol.Code, text string) *protocol.ErrorBody {
		return &protocol.ErrorBody{Code: code, Text: text}
	}
	a := contract.ReadArgs(m.Body)
	switch m.Name {
	case contract.ClientSetUserVars:
		if err := rt.setUserVars(session, a.Any("vars")); errors.Is(err, errRoomBusy) {
			return nil, fail(protocol.CodeRateLimited, err.Error())
		} else if err != nil {
			return nil, fail(protocol.CodeBadRequest, err.Error())
		}
	case contract.ClientUserMessage:
		to, body := a.Str("to"), a.Any("body")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		if err := checkRelay(body); err != nil {
			return nil, fail(protocol.CodeBadRequest, err.Error())
		}
		err := rt.toClient(to, contract.ClientUserMessage, map[string]any{"player": session, "body": body})
		if errors.Is(err, router.ErrNotFound) {
			return nil, fail(protocol.CodeNotFound, "no such player")
		}
		if err != nil {
			return nil, fail(protocol.CodeInternal, "the message could not be delivered")
		}
	case contract.ClientAdminLogin:
		token := a.Str("token")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		want := rt.cfg.AdminToken
		if want == "" || subtle.ConstantTimeCompare([]byte(token), []byte(want)) != 1 {
			rt.cfg.Logger.Warn("admin login refused", "session", session)
			return nil, fail(protocol.CodeForbidden, "wrong admin token")
		}
		rt.updateUser(session, func(u *user) { u.admin = true })
		rt.cfg.Logger.Info("admin logged in", "session", session)
	case contract.ClientAdminBroadcast:
		if !rt.isAdmin(session) {
			return nil, fail(protocol.CodeForbidden, "not an admin")
		}
		body := a.Any("body")
		if a.Err != nil {
			return nil, fail(protocol.CodeBadRequest, a.Err.Error())
		}
		return map[string]any{"sent": rt.broadcastAll(body)}, nil
	default:
		return nil, fail(protocol.CodeNotFound, "no server request "+m.Name)
	}
	return nil, nil
}

// setUserVars applies a change to session's user variables and tells the
// other players of every room the session is in. While one of those rooms
// has too many events waiting, it changes nothing and fails with
// errRoomBusy.
func (rt *Runtime) setUserVars(session string, change any) error {
	rooms := rt.roomsOf(session)
	for _, r := range rooms {
		if r.busy() {
			return errRoomBusy
		}
	}
	var cm map[string]any
	var err error
	rt.updateUser(session, func(u *user) {
		var next map[string]any
		if next, cm, err = applyVars(u.vars, change); err == nil {
			u.vars = next
		}
	})
	if err != nil {
		return err
	}
	ev := userVarsChanged{player: session, change: cm}
	for _, r := range rooms {
		// The room was not busy just now; quick joins and the core's own
		// events may have filled it since.
		if err := r.offer(ev); errors.Is(err, errRoomBusy) {
			rt.cfg.Logger.Warn("user variables change not told to a busy room", "room", r.id, "player", session)
		}
	}
	return nil
}

// roomsOf returns the rooms session's player is in.
func (rt *Runtime) roomsOf(session string) []*room {
	var out []*room
	for _, g := range rt.games {
		g.mu.Lock()
		rooms := g.roomsLocked()
		g.mu.Unlock()
		for _, r := range rooms {
			if r.isMember(session) {
				out = append(out, r)
			}
		}
	}
	return out
}

// updateUser changes what the lobby keeps about session. A session that
// ended meanwhile keeps nothing: it is checked after the change, so a
// session that ends later is forgotten by SessionEnded.
func (rt *Runtime) updateUser(session string, change func(*user)) {
	rt.mu.Lock()
	u := rt.users[session]
	if u == nil {
		u = &user{}
		rt.users[session] = u
	}
	change(u)
	rt.mu.Unlock()
	if live := rt.cfg.SessionLive; live != nil && !live(session) {
		rt.forgetUser(session)
	}
}

func (rt *Runtime) forgetUser(session string) {
	rt.mu.Lock()
	delete(rt.users, session)
	rt.mu.Unlock()
}

// userVars returns session's user variables, which the caller must not
// change.
func (rt *Runtime) userVars(session string) map[string]any {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if u := rt.users[session]; u != nil {
		return u.vars
	}
	return nil
}

func (rt *Runtime) isAdmin(session string) bool {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	u := rt.users[session]
	return u != nil && u.admin
}

// broadcastAll sends an admin message to every live client session and
// returns how many it reached.
func (rt *Runtime) broadcastAll(body any) uint64 {
	if rt.cfg.Sessions == nil {
		return 0
	}
	var sent uint64
	for _, s := range rt.cfg.Sessions() {
		if rt.toClient(s, contract.ClientAdminMessage, body) == nil {
			sent++
		}
	}
	return sent
}

// toClient sends a message from the server to a client session.
func (rt *Runtime) toClient(session, name string, body any) error {
	ctx, cancel := context.WithTimeout(context.Background(), deliverTimeout)
	defer cancel()
	return rt.router.ToClient(ctx, bus.Server, session,
		protocol.Message{Kind: protocol.KindMessage, Name: name, Body: body})
}
