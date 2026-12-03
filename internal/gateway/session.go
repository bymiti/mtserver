package gateway

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/protocol"
)

// Errors for work on a session that has moved on.
var (
	// errSessionEnded reports a session that has ended.
	errSessionEnded = errors.New("gateway: session ended")
	// errReplaced reports a connection that a resume replaced.
	errReplaced = errors.New("gateway: connection replaced by a resume")
)

// sent is one session message waiting for the client's acknowledgement.
type sent struct {
	id      uint64
	payload []byte
}

// session is one client session. It outlives its connections: while
// detached it keeps numbering and buffering messages, and the client can
// resume it until the resume window closes.
type session struct {
	srv *Server
	id  string
	sub bus.Subscription

	mu       sync.Mutex
	writeMax int    // largest frame payload the client accepts
	lastSent uint64 // ID of the last session message sent to the client
	lastRecv uint64 // ID of the last session message received from it
	unacked  []sent // sent messages the client has not acknowledged
	conn     *conn  // the attached connection, or nil while detached
	expiry   *time.Timer
	ended    bool
}

// pump moves messages from the bus into the session until it ends.
func (s *session) pump() {
	for e := range s.sub.C() {
		if err := s.send(e.Message); err != nil && !errors.Is(err, errSessionEnded) {
			s.srv.cfg.Logger.Warn("dropping a message for a client",
				"session", s.id, "from", e.From, "err", err)
		}
	}
}

// send numbers m as the next session message, keeps it for replay and
// wakes the attached connection's writer.
func (s *session) send(m protocol.Message) error {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return errSessionEnded
	}
	m.ID = s.lastSent + 1
	payload, err := m.Marshal()
	if err == nil && len(payload) > s.writeMax {
		err = fmt.Errorf("message is %d bytes, the client accepts %d", len(payload), s.writeMax)
	}
	if err != nil {
		s.mu.Unlock()
		return err
	}
	if len(s.unacked) >= s.srv.cfg.ReplayLimit {
		s.mu.Unlock()
		s.srv.cfg.Logger.Warn("session ends: replay buffer full", "session", s.id)
		s.end("overflow")
		return errSessionEnded
	}
	s.lastSent = m.ID
	s.unacked = append(s.unacked, sent{id: m.ID, payload: payload})
	c := s.conn
	s.mu.Unlock()
	if c != nil {
		c.wake()
	}
	return nil
}

// sendError sends an error to the client: an answer to request replyTo, or
// an unsolicited one when replyTo is 0.
func (s *session) sendError(replyTo uint64, target protocol.Target, e protocol.ErrorBody) {
	m := protocol.Message{Kind: protocol.KindError, ReplyTo: replyTo, Target: target, Body: e.Body()}
	if err := s.send(m); err != nil && !errors.Is(err, errSessionEnded) {
		s.srv.cfg.Logger.Warn("sending an error to a client", "session", s.id, "err", err)
	}
}

// received records session message id from the client on c. IDs must
// arrive in order, one higher each time. It fails with errReplaced when c
// is no longer the session's connection, so a replaced connection cannot
// move the count a resume already reported.
func (s *session) received(c *conn, id uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != c {
		return errReplaced
	}
	if id != s.lastRecv+1 {
		return fmt.Errorf("message ID %d, want %d", id, s.lastRecv+1)
	}
	s.lastRecv = id
	return nil
}

// lastReceived returns the ID of the last session message received.
func (s *session) lastReceived() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastRecv
}

// ack drops the messages the client acknowledged with lastReceived.
func (s *session) ack(lastReceived uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ackLocked(lastReceived)
}

func (s *session) ackLocked(lastReceived uint64) error {
	if lastReceived > s.lastSent {
		return fmt.Errorf("acknowledged ID %d, but only %d were sent", lastReceived, s.lastSent)
	}
	n := 0
	for n < len(s.unacked) && s.unacked[n].id <= lastReceived {
		n++
	}
	if n > 0 {
		s.unacked = append(s.unacked[:0], s.unacked[n:]...)
	}
	return nil
}

// pendingFor returns the payloads of messages after ID after, for c to
// write, and the ID of the last one. It returns nothing when c is no longer
// the attached connection.
func (s *session) pendingFor(c *conn, after uint64) ([][]byte, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != c {
		return nil, after
	}
	var out [][]byte
	for _, m := range s.unacked {
		if m.id > after {
			out = append(out, m.payload)
			after = m.id
		}
	}
	return out, after
}

// checkResume reports whether a client that last received ID lastReceived
// can resume: the session is live, and every message after lastReceived is
// still held.
func (s *session) checkResume(lastReceived uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkResumeLocked(lastReceived)
}

func (s *session) checkResumeLocked(lastReceived uint64) error {
	if s.ended {
		return errSessionEnded
	}
	if lastReceived > s.lastSent {
		return fmt.Errorf("client claims ID %d, but only %d were sent", lastReceived, s.lastSent)
	}
	firstHeld := s.lastSent + 1
	if len(s.unacked) > 0 {
		firstHeld = s.unacked[0].id
	}
	if lastReceived+1 < firstHeld {
		return fmt.Errorf("messages after %d are no longer held", lastReceived)
	}
	return nil
}

// attach makes c the session's connection. lastReceived is the client's
// acknowledgement and writeMax its frame limit. It returns the connection
// c replaces, if any, and the server's last received ID.
func (s *session) attach(c *conn, lastReceived uint64, writeMax int) (*conn, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkResumeLocked(lastReceived); err != nil {
		return nil, 0, err
	}
	if err := s.ackLocked(lastReceived); err != nil {
		return nil, 0, err
	}
	if s.expiry != nil {
		s.expiry.Stop()
		s.expiry = nil
	}
	old := s.conn
	s.conn = c
	s.writeMax = writeMax
	return old, s.lastRecv, nil
}

// detach unbinds c after its connection dropped and starts the resume
// window. It does nothing if another connection has taken over.
func (s *session) detach(c *conn) {
	s.mu.Lock()
	if s.conn != c || s.ended {
		s.mu.Unlock()
		return
	}
	s.conn = nil
	window := s.srv.cfg.ResumeWindow
	s.expiry = time.AfterFunc(window, s.expire)
	s.mu.Unlock()
	s.srv.touchToken(s.id, window)
}

// expire ends the session when its resume window closes while detached.
func (s *session) expire() {
	if !s.srv.enter() {
		return // shutting down; the token expires in Redis on its own
	}
	defer s.srv.wg.Done()
	s.mu.Lock()
	if s.conn != nil || s.ended {
		s.mu.Unlock()
		return
	}
	s.ended = true
	s.mu.Unlock()
	s.release(true)
}

// end ends the session: its token stops working and its connection, if any,
// gets a bye with reason that says not to resume. An empty reason closes
// the connection without a bye.
func (s *session) end(reason string) { s.endFrom(nil, reason) }

// endFrom ends the session as end does, but only while from is its
// connection; nil means any.
func (s *session) endFrom(from *conn, reason string) {
	s.mu.Lock()
	if s.ended || (from != nil && s.conn != from) {
		s.mu.Unlock()
		return
	}
	s.ended = true
	c := s.conn
	s.conn = nil
	if s.expiry != nil {
		s.expiry.Stop()
	}
	s.mu.Unlock()
	s.release(true)
	if c == nil {
		return
	}
	if reason == "" {
		c.kill()
		return
	}
	bye, _ := protocol.Bye{Reason: reason}.Message()
	payload, _ := bye.Marshal()
	c.closeWith(payload)
}

// stop ends the session's in-memory state at shutdown and leaves its token
// in Redis to expire.
func (s *session) stop() {
	s.mu.Lock()
	s.ended = true
	s.conn = nil
	if s.expiry != nil {
		s.expiry.Stop()
	}
	s.mu.Unlock()
	s.release(false)
}

// release frees what the session holds outside itself.
func (s *session) release(deleteToken bool) {
	s.srv.removeSession(s)
	s.sub.Close()
	if deleteToken {
		s.srv.deleteToken(s.id)
	}
}
