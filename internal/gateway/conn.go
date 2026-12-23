package gateway

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/transport"
	"github.com/bymiti/mtserver/pkg/wire"
)

// conn is one client connection. Its reader runs in serveConn's goroutine
// and its writer in a goroutine of its own, the only one that writes after
// the handshake.
type conn struct {
	srv    *Server
	t      transport.Conn
	ctx    context.Context // ends when the connection is dropped
	cancel context.CancelFunc

	mu      sync.Mutex
	ready   bool   // the writer is running
	pong    []byte // the latest pong waiting for the writer, if any
	final   []byte // payload to write last before closing, if closing
	closing bool

	// unconfirmed is the token sent in a resumed reply, until the client's
	// first message shows it arrived. Only the reader uses it.
	unconfirmed []byte
	// pace slows down a client that sends too fast. Only the reader uses
	// it, as do the callbacks for WebSocket control frames, which run
	// inside its reads.
	pace *pacer
	// excess bounds the messages refused by readLoop instead of waiting for
	// pace. Only the reader uses it.
	excess pacer
	// overSince is when the client last went over its pace, or zero once it
	// has slowed down again. Only the reader uses it.
	overSince time.Time
	// refusedAt is when the client was last told that one-way messages
	// were refused. Only the reader uses it.
	refusedAt time.Time

	wakeC      chan struct{}
	writerDone chan struct{}
	killOnce   sync.Once
}

// fatal is a connection error the server reports to the client before it
// closes the connection.
type fatal struct {
	code protocol.Code
	text string
	// details is the error body's details value, or nil.
	details any
}

func (f *fatal) Error() string { return string(f.code) + ": " + f.text }

func fail(code protocol.Code, text string) *fatal { return &fatal{code: code, text: text} }

// serveConn runs one connection from handshake to close, holding its client
// to pace.
func (s *Server) serveConn(t transport.Conn, pace *pacer) {
	ctx, cancel := context.WithCancel(context.Background())
	c := &conn{
		srv: s, t: t, ctx: ctx, cancel: cancel,
		wakeC: make(chan struct{}, 1), writerDone: make(chan struct{}),
		pace: pace, excess: s.cfg.newExcessPacer(),
	}
	if !s.addConn(c) {
		c.kill()
		return
	}
	defer s.removeConn(c)

	sess, after, f := c.handshake()
	if f != nil {
		c.writeFatalNow(f)
		c.kill()
		if sess != nil {
			sess.detach(c)
		}
		return
	}
	c.mu.Lock()
	c.ready = true
	c.mu.Unlock()
	go c.writeLoop(sess, after)
	// The first pass replays what the session holds after a resume.
	c.wake()

	if f := c.readLoop(sess); f != nil {
		c.closeWithError(f)
	}
	c.mu.Lock()
	graceful := c.closing
	c.mu.Unlock()
	if !graceful {
		c.kill()
	}
	<-c.writerDone
	c.kill()
	sess.detach(c)
}

// kill drops the connection at once.
func (c *conn) kill() {
	c.killOnce.Do(func() {
		c.cancel()
		_ = c.t.Close()
	})
}

func (c *conn) wake() {
	select {
	case c.wakeC <- struct{}{}:
	default:
	}
}

// queuePong has the writer send payload as the pong for the latest ping.
// A pong still waiting is replaced, since the newer one acknowledges
// everything the older one did, so a client that pings faster than it
// reads holds at most one pong in memory.
func (c *conn) queuePong(payload []byte) {
	c.mu.Lock()
	if !c.closing {
		c.pong = payload
	}
	c.mu.Unlock()
	c.wake()
}

// closeWith has the writer send every pending message, then payload, and
// then close the connection. A connection still in its handshake is
// dropped instead.
func (c *conn) closeWith(payload []byte) {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		return
	}
	c.closing = true
	c.final = payload
	ready := c.ready
	c.mu.Unlock()
	if !ready {
		c.kill() // nothing was promised to a client still in its handshake
		return
	}
	c.wake()
}

func (c *conn) closeWithError(f *fatal) {
	m, err := protocol.NewError(0, 0, protocol.ErrorBody{Code: f.code, Text: f.text, Details: f.details})
	if err != nil {
		c.kill()
		return
	}
	payload, _ := m.Marshal()
	c.closeWith(payload)
}

// writeLoop writes the pending pong, then the session's messages
// after ID after, each time it is woken, until the connection closes. When
// the client leaves much unacknowledged it adds a ping, which the client
// answers with an acknowledgement long before its next heartbeat is due.
func (c *conn) writeLoop(sess *session, after uint64) {
	defer close(c.writerDone)
	for {
		select {
		case <-c.wakeC:
		case <-c.ctx.Done():
			return
		}
		c.mu.Lock()
		pong := c.pong
		c.pong = nil
		closing, final := c.closing, c.final
		c.mu.Unlock()

		if pong != nil && !c.write(pong) {
			return
		}
		var msgs [][]byte
		msgs, after = sess.pendingFor(c, after)
		for _, p := range msgs {
			if !c.write(p) {
				return
			}
		}
		if closing {
			if final != nil {
				c.write(final)
			}
			c.kill()
			return
		}
		if sess.askAck(c) {
			ping := protocol.Heartbeat{LastReceived: sess.lastReceived()}.Ping()
			payload, _ := ping.Marshal()
			if !c.write(payload) {
				return
			}
		}
	}
}

// write sends one payload, dropping the connection when it fails.
func (c *conn) write(p []byte) bool {
	ctx, cancel := context.WithTimeout(c.ctx, c.srv.cfg.WriteTimeout)
	defer cancel()
	if err := c.t.Write(ctx, p); err != nil {
		c.srv.cfg.Logger.Debug("write failed", "remote", c.t.RemoteAddr(), "err", err)
		c.kill()
		return false
	}
	return true
}

// writeFatalNow sends a connection error during the handshake, before the
// writer runs.
func (c *conn) writeFatalNow(f *fatal) {
	if f.code == "" {
		return
	}
	m, err := protocol.NewError(0, 0, protocol.ErrorBody{Code: f.code, Text: f.text, Details: f.details})
	if err != nil {
		return
	}
	payload, _ := m.Marshal()
	c.write(payload)
}

// read waits for the next message, for at most the read timeout, and
// returns it with what it costs of the byte rate: its size on the wire or
// after decompression, whichever is larger. The wire size counts because a
// compressed payload can be large and hold next to nothing, yet take long
// to decompress.
func (c *conn) read() (protocol.Message, int, error) {
	ctx, cancel := context.WithTimeout(c.ctx, c.srv.cfg.readTimeout())
	defer cancel()
	p, err := c.t.Read(ctx)
	if err != nil {
		return protocol.Message{}, 0, readError(err)
	}
	m, err := protocol.Unmarshal(p)
	if err != nil {
		return protocol.Message{}, 0, fail(protocol.CodeBadFrame, err.Error())
	}
	return m, max(len(p), c.t.WireSize()), nil
}

// readError turns a transport error into a fatal error when the client sent
// something invalid, and passes other errors (a drop, a timeout) through.
func readError(err error) error {
	switch {
	case errors.Is(err, wire.ErrFrameTooLarge):
		return fail(protocol.CodeFrameTooLarge, err.Error())
	case errors.Is(err, wire.ErrMalformed):
		return fail(protocol.CodeBadFrame, err.Error())
	}
	return err
}

// readLoop handles the client's messages until the connection drops or a
// fatal error occurs, which it returns.
func (c *conn) readLoop(sess *session) *fatal {
	for {
		m, size, err := c.read()
		if err != nil {
			var f *fatal
			if errors.As(err, &f) {
				return f
			}
			return nil // dropped, timed out or closed by the server
		}
		// A client over its rate waits here, before its message is counted,
		// so none is lost: one still waiting when the connection closes is
		// sent again after a resume. But its acknowledgements wait in the
		// same line. When the session suffers from that, and the client has
		// been over its rate for more than a moment, the server refuses what
		// is in front of them instead of waiting.
		now := time.Now()
		wait := c.pace.take(now, size)
		refuse := c.overLong(now, wait) && isSessionKind(m.Kind) && sess.starved(c)
		if refuse {
			c.pace.giveBack(size)
			wait = c.excess.take(now, size)
		}
		if !pause(c.ctx, wait) {
			return nil
		}
		if c.unconfirmed != nil {
			c.srv.confirmToken(sess, c, c.unconfirmed)
			c.unconfirmed = nil
		}
		if sess.touchDue(time.Now()) {
			c.srv.touchToken(sess.id, c.srv.cfg.attachedTTL())
		}
		done, f := c.handle(sess, m, refuse)
		if f != nil || done {
			return f
		}
	}
}

// refuseAfter is how long a client may stay over its pace before its
// messages can be refused. A burst a little over the allowance takes less
// and only waits, even from a client that is behind for another reason, such
// as one that has just resumed.
const refuseAfter = time.Second

// overLong notes whether the message that has to wait for wait is over the
// client's pace, and reports whether it is and the client has been over for
// refuseAfter. Single messages that find room in between do not show that
// the client slowed down, only an allowance that fills up again does.
func (c *conn) overLong(now time.Time, wait time.Duration) bool {
	if wait == 0 {
		if c.pace.recovered() {
			c.overSince = time.Time{}
		}
		return false
	}
	if c.overSince.IsZero() {
		c.overSince = now
	}
	return now.Sub(c.overSince) >= refuseAfter
}

// isSessionKind reports whether k numbers its messages, unlike heartbeats
// and the bye.
func isSessionKind(k protocol.Kind) bool {
	switch k {
	case protocol.KindRequest, protocol.KindReply, protocol.KindMessage, protocol.KindError:
		return true
	}
	return false
}

// refusedEvery is the shortest gap between two errors that tell a client
// its one-way messages are refused.
const refusedEvery = time.Second

// refuse answers m, which counts as received, instead of passing it on:
// each request, and one-way messages at most once a second, since an error
// for each would add to what the client has to catch up with.
func (c *conn) refuse(sess *session, m protocol.Message) {
	e := protocol.ErrorBody{Code: protocol.CodeRateLimited, Text: "messages arrive too fast; some are dropped"}
	switch m.Kind {
	case protocol.KindRequest:
		sess.sendError(m.ID, m.Target, e)
	case protocol.KindMessage:
		if now := time.Now(); now.Sub(c.refusedAt) >= refusedEvery {
			c.refusedAt = now
			sess.sendError(0, m.Target, e)
		}
	}
}

// handle acts on one message from the client, refusing a session message
// when refuse is set. done means the connection ends without an error.
func (c *conn) handle(sess *session, m protocol.Message, refuse bool) (done bool, f *fatal) {
	switch m.Kind {
	case protocol.KindPing, protocol.KindPong:
		hb, err := protocol.ParseHeartbeat(m)
		if err != nil {
			return false, fail(protocol.CodeBadFrame, err.Error())
		}
		if err := sess.ack(hb.LastReceived); err != nil {
			return false, fail(protocol.CodeProtocolViolation, err.Error())
		}
		if m.Kind == protocol.KindPing {
			pong := protocol.Heartbeat{LastReceived: sess.lastReceived()}.Pong()
			payload, _ := pong.Marshal()
			c.queuePong(payload)
		} else {
			c.wake() // the session may need to ask again already
		}
		return false, nil
	case protocol.KindBye:
		bye, err := protocol.ParseBye(m)
		if err != nil {
			return false, fail(protocol.CodeBadFrame, err.Error())
		}
		if !bye.Resume {
			sess.endFrom(c, "")
		}
		return true, nil
	case protocol.KindRequest, protocol.KindReply, protocol.KindMessage, protocol.KindError:
		// Counting and routing happen under the hold lock, so once Hold
		// returns every message counted has reached the bus.
		c.srv.holdMu.RLock()
		defer c.srv.holdMu.RUnlock()
		if c.srv.held {
			// The server takes no more messages before handing over; the
			// message is not counted, so the client resends it after
			// resuming on the next server.
			return false, nil
		}
		err := sess.received(c, m.ID)
		if errors.Is(err, errReplaced) {
			return true, nil
		}
		if errors.Is(err, errSessionEnded) {
			// The session ended, or shutdown saved it, before this message,
			// so it is neither counted nor routed; after a shutdown the
			// client resends it when it resumes. The connection stays open
			// for the bye.
			return false, nil
		}
		if err != nil {
			return false, fail(protocol.CodeProtocolViolation, err.Error())
		}
		if refuse {
			c.refuse(sess, m)
		} else {
			c.route(sess, m)
		}
		return false, nil
	}
	return false, fail(protocol.CodeProtocolViolation, m.Kind.String()+" after the handshake")
}
