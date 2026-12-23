package gateway

import (
	"context"
	"errors"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/router"
	"github.com/bymiti/mtserver/pkg/wire"
)

// dropped is a handshake failure with nothing to tell the client, because
// the connection is already gone.
var dropped = &fatal{}

// maxFirstMessage is the largest first message a client may send, so a
// connection that has proven nothing costs little memory.
const maxFirstMessage = 8 << 10

// handshake reads the client's hello or resume and answers it. It returns
// the session, the ID after which the writer starts sending the session's
// messages, and a fatal error if the handshake failed. The session is
// returned even on failure once the connection is attached to it.
func (c *conn) handshake() (*session, uint64, *fatal) {
	c.t.SetLimits(maxFirstMessage, wire.DefaultMaxFrame)
	ctx, cancel := context.WithTimeout(c.ctx, c.srv.cfg.HandshakeTimeout)
	p, err := c.t.Read(ctx)
	cancel()
	if err != nil {
		var f *fatal
		if errors.As(readError(err), &f) {
			return nil, 0, f
		}
		return nil, 0, dropped
	}
	m, err := protocol.Unmarshal(p)
	if err != nil {
		return nil, 0, fail(protocol.CodeBadFrame, err.Error())
	}
	switch m.Kind {
	case protocol.KindHello:
		return c.hello(m)
	case protocol.KindResume:
		return c.resume(m)
	}
	return nil, 0, fail(protocol.CodeProtocolViolation, "the first message must be hello or resume")
}

func negotiate(offered []uint64) (uint64, *fatal) {
	v, err := protocol.Negotiate(offered, protocol.SupportedVersions)
	if err != nil {
		versions := make([]any, len(protocol.SupportedVersions))
		for i, sv := range protocol.SupportedVersions {
			versions[i] = sv
		}
		return 0, &fatal{
			code: protocol.CodeUnsupportedVersion, text: err.Error(),
			details: map[string]any{"versions": versions},
		}
	}
	return v, nil
}

func (c *conn) welcome(version uint64, sess *session, token []byte) protocol.Welcome {
	cfg := c.srv.cfg
	return protocol.Welcome{
		Version:        version,
		Session:        sess.id,
		Token:          token,
		MaxFrame:       uint64(cfg.MaxFrame),
		HeartbeatMS:    uint64(cfg.Heartbeat.Milliseconds()),
		ResumeWindowMS: uint64(cfg.ResumeWindow.Milliseconds()),
	}
}

// hello starts a new session.
func (c *conn) hello(m protocol.Message) (*session, uint64, *fatal) {
	h, err := protocol.ParseHello(m)
	if err != nil {
		return nil, 0, fail(protocol.CodeBadFrame, err.Error())
	}
	version, f := negotiate(h.Versions)
	if f != nil {
		return nil, 0, f
	}
	token := protocol.NewResumeToken()
	sess, err := c.srv.newSession(int(h.MaxFrame), token)
	if errors.Is(err, errServerFull) {
		c.srv.cfg.Logger.Debug("session refused: the server holds its most sessions", "remote", c.t.RemoteAddr())
		return nil, 0, fail(protocol.CodeRateLimited, "the server is full; try again later")
	}
	if err != nil {
		c.srv.cfg.Logger.Error("creating a session", "err", err)
		return nil, 0, fail(protocol.CodeInternal, "the session could not be created")
	}
	if _, _, err := sess.attach(c, 0, int(h.MaxFrame)); err != nil {
		return nil, 0, fail(protocol.CodeInternal, err.Error())
	}
	reply, err := c.welcome(version, sess, token).Message()
	if err != nil {
		return sess, 0, fail(protocol.CodeInternal, err.Error())
	}
	if !c.writeMessage(reply) {
		return sess, 0, dropped
	}
	c.t.SetLimits(c.srv.cfg.MaxFrame, int(h.MaxFrame))
	c.srv.cfg.Logger.Debug("session started", "session", sess.id, "remote", c.t.RemoteAddr())
	return sess, 0, nil
}

// resume continues an existing session on this connection. The token is
// checked before anything about the session is told to the client.
func (c *conn) resume(m protocol.Message) (*session, uint64, *fatal) {
	r, err := protocol.ParseResume(m)
	if err != nil {
		return nil, 0, fail(protocol.CodeBadFrame, err.Error())
	}
	version, f := negotiate(r.Versions)
	if f != nil {
		return nil, 0, f
	}
	token := protocol.NewResumeToken()
	sess, f := c.srv.claimSession(r.Session, r.Token, token, int(r.MaxFrame))
	if f != nil {
		return nil, 0, f
	}
	// From here on the token r.Token keeps working until the client uses
	// this connection, so a failure below leaves the session resumable.
	old, lastRecv, err := sess.attach(c, r.LastReceived, int(r.MaxFrame))
	if errors.Is(err, errSessionEnded) && c.srv.isClosing() {
		// Shutdown saved the session meanwhile. The client hears nothing
		// and resumes it on the next server.
		return nil, 0, dropped
	}
	if err != nil {
		f := fail(protocol.CodeResumeRejected, err.Error())
		var tl *heldTooLargeError
		if errors.As(err, &tl) {
			f.details = map[string]any{"max_frame": uint64(tl.size)}
		}
		return nil, 0, f
	}
	if old != nil {
		old.kill() // the client moved to this connection before the drop was noticed
	}
	reply, err := protocol.Resumed{Welcome: c.welcome(version, sess, token), LastReceived: lastRecv}.Message()
	if err != nil {
		return sess, 0, fail(protocol.CodeInternal, err.Error())
	}
	if !c.writeMessage(reply) {
		return sess, 0, dropped
	}
	c.unconfirmed = token
	c.t.SetLimits(c.srv.cfg.MaxFrame, int(r.MaxFrame))
	c.srv.cfg.Logger.Debug("session resumed", "session", sess.id, "remote", c.t.RemoteAddr())
	return sess, r.LastReceived, nil
}

func (c *conn) writeMessage(m protocol.Message) bool {
	payload, err := m.Marshal()
	if err != nil {
		return false
	}
	return c.write(payload)
}

// route passes a session message from the client to its room or game, and
// answers with not_found when nothing is there. The message is already
// counted as received, so a connection drop does not cut its delivery
// short; only a room that stays busy past Config.BusyWait does. A request
// or one-way message that cannot be delivered gets an error back.
func (c *conn) route(sess *session, m protocol.Message) {
	if isUDPBind(m) {
		c.srv.bindUDP(sess, m)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.srv.cfg.BusyWait)
	err := c.srv.router.FromClient(ctx, sess.id, m)
	cancel()
	var e protocol.ErrorBody
	switch {
	case err == nil:
		return
	case errors.Is(err, router.ErrNotFound):
		e = protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "no such target"}
	case errors.Is(err, context.DeadlineExceeded):
		c.srv.cfg.Logger.Debug("client message refused: the target is busy", "session", sess.id, "target", m.Target)
		e = protocol.ErrorBody{Code: protocol.CodeRateLimited, Text: "the room is busy; try again later"}
	default:
		c.srv.cfg.Logger.Warn("routing a client message", "session", sess.id, "err", err)
		e = protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the message could not be delivered"}
	}
	switch m.Kind {
	case protocol.KindRequest:
		sess.sendError(m.ID, m.Target, e)
	case protocol.KindMessage:
		sess.sendError(0, m.Target, e)
	}
}
