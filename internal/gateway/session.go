package gateway

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/protocol"
)

// Errors for work on a session that has moved on.
var (
	// errSessionEnded reports a session that has ended.
	errSessionEnded = errors.New("gateway: session ended")
	// errReplaced reports a connection that a resume replaced.
	errReplaced = errors.New("gateway: connection replaced by a resume")
	// errNoSpace reports a message that may be dropped and does not fit in
	// what is left of a session's replay buffer.
	errNoSpace = errors.New("gateway: no space left for a message that may be dropped")
)

// tooLargeError reports a session message larger than the client accepts.
type tooLargeError struct {
	size, limit int
}

func (e *tooLargeError) Error() string {
	return fmt.Sprintf("a message for the client is %d bytes, over the %d it accepts", e.size, e.limit)
}

// heldTooLargeError reports a resume whose max_frame is smaller than a
// message the session still has to replay.
type heldTooLargeError struct {
	size, limit int
}

func (e *heldTooLargeError) Error() string {
	return fmt.Sprintf("a message waiting for replay is %d bytes, over max_frame %d", e.size, e.limit)
}

// sent is one session message waiting for the client's acknowledgement.
type sent struct {
	id      uint64
	payload []byte
}

// session is one client session. It outlives its connections: while
// detached it keeps numbering and buffering messages, and the client can
// resume it until the resume window closes.
type session struct {
	srv      *Server
	id       string
	sub      bus.Subscription
	pumpDone chan struct{} // closed when pump returns

	mu        sync.Mutex
	writeMax  int       // largest frame payload the client accepts
	lastSent  uint64    // ID of the last session message sent to the client
	lastRecv  uint64    // ID of the last session message received from it
	unacked   []sent    // sent messages the client has not acknowledged
	heldBytes int       // total payload size of unacked
	conn      *conn     // the attached connection, or nil while detached
	lastTouch time.Time // when the token's time to live was last reset
	expiry    *time.Timer
	ended     bool
	pinged    bool        // the server's ping has had no answer yet
	dropped   bool        // a message was dropped since the last acknowledgement
	udp       *udpBinding // the session's datagram binding, if any
}

// pump moves messages from the bus into the session until it ends. A
// message that cannot be sent becomes an error for the client, so a client
// waiting on a reply hears about it.
//
// Two kinds of message are dropped without a word when the client does not
// keep up. An unreliable one that cannot go in a datagram is worthless
// once late, so it is never kept for a client that is away or behind. One
// that another client sent is dropped while the session holds more than
// half of what it may, so no client can fill another's replay buffer and
// end its session. For the same reason either is dropped when it alone is
// larger than the space left.
func (s *session) pump() {
	defer close(s.pumpDone)
	for e := range s.sub.C() {
		if e.Unreliable {
			if s.sendUnreliable(e.Message) {
				continue
			}
			if s.behind() {
				s.noteDropped()
				continue
			}
		}
		relay := isRelay(e.Message)
		if relay && s.overHalf() {
			s.noteDropped()
			s.srv.cfg.Logger.Debug("dropping a message from another client: the session is behind",
				"session", s.id, "from", e.From, "name", e.Message.Name)
			continue
		}
		err := s.keep(e.Message, relay || e.Unreliable)
		if err == nil || errors.Is(err, errSessionEnded) {
			continue
		}
		if errors.Is(err, errNoSpace) {
			s.srv.cfg.Logger.Debug("dropping a message that does not fit in the replay buffer",
				"session", s.id, "from", e.From, "name", e.Message.Name)
			continue
		}
		s.srv.cfg.Logger.Warn("dropping a message for a client",
			"session", s.id, "from", e.From, "err", err)
		body := protocol.ErrorBody{Code: protocol.CodeInternal, Text: "a message for this session was dropped"}
		var tl *tooLargeError
		if errors.As(err, &tl) {
			body.Text = tl.Error()
			body.Details = map[string]any{"size": uint64(tl.size)}
		}
		s.sendError(e.Message.ReplyTo, e.Message.Target, body)
	}
}

// send numbers m as the next session message, keeps it for replay and
// wakes the attached connection's writer. A session with no space left for
// m ends.
func (s *session) send(m protocol.Message) error { return s.keep(m, false) }

// keep is send, except that a droppable m that finds no space left fails
// with errNoSpace and the session goes on.
func (s *session) keep(m protocol.Message, droppable bool) error {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return errSessionEnded
	}
	m.ID = s.lastSent + 1
	payload, err := m.Marshal()
	if err != nil {
		s.mu.Unlock()
		return err
	}
	if limit := min(s.writeMax, s.srv.cfg.ReplayBytes); len(payload) > limit {
		s.mu.Unlock()
		return &tooLargeError{size: len(payload), limit: limit}
	}
	if len(s.unacked) >= s.srv.cfg.ReplayLimit || s.heldBytes+len(payload) > s.srv.cfg.ReplayBytes {
		s.mu.Unlock()
		if droppable {
			return errNoSpace
		}
		s.srv.cfg.Logger.Warn("session ends: replay buffer full", "session", s.id)
		s.end("overflow")
		return errSessionEnded
	}
	s.lastSent = m.ID
	s.unacked = append(s.unacked, sent{id: m.ID, payload: payload})
	s.holdLocked(len(payload))
	c := s.conn
	s.mu.Unlock()
	if c != nil {
		c.wake()
	}
	s.srv.trimReplay()
	return nil
}

// holdLocked counts n more payload bytes held for replay, or fewer when n
// is negative. An ended session no longer counts towards the server's
// total. s.mu is held.
func (s *session) holdLocked(n int) {
	s.heldBytes += n
	if !s.ended {
		s.srv.replayHeld.Add(int64(n))
	}
}

// endLocked marks the session as ended and takes what it holds off the
// server's total. s.mu is held.
func (s *session) endLocked() {
	s.srv.replayHeld.Add(-int64(s.heldBytes))
	s.ended = true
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
// move the count a resume already reported, and with errSessionEnded once
// the session has ended or shutdown has saved it, so the count stays the
// saved one.
func (s *session) received(c *conn, id uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return errSessionEnded
	}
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

// attachedTo reports whether c is the session's connection.
func (s *session) attachedTo(c *conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conn == c
}

// touchDue reports whether the token's time to live should be reset now,
// at most once per heartbeat interval, and records the reset when it is.
func (s *session) touchDue(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Sub(s.lastTouch) < s.srv.cfg.Heartbeat {
		return false
	}
	s.lastTouch = now
	return true
}

// ack drops the messages the client acknowledged with lastReceived in a
// ping or pong. Either answers the server's own ping.
func (s *session) ack(lastReceived uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pinged, s.dropped = false, false
	return s.ackLocked(lastReceived)
}

func (s *session) ackLocked(lastReceived uint64) error {
	if lastReceived > s.lastSent {
		return fmt.Errorf("acknowledged ID %d, but only %d were sent", lastReceived, s.lastSent)
	}
	n, size := 0, 0
	for n < len(s.unacked) && s.unacked[n].id <= lastReceived {
		size += len(s.unacked[n].payload)
		n++
	}
	s.holdLocked(-size)
	if n > 0 {
		// Delete also clears the space it frees, so the payloads do not stay
		// in memory once they no longer count.
		s.unacked = slices.Delete(s.unacked, 0, n)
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

// checkResumeLocked reports whether a client that last received ID
// lastReceived and accepts frames up to writeMax bytes can resume: the
// session is live, every message after lastReceived is still held, and
// each of them fits the client's frame limit.
func (s *session) checkResumeLocked(lastReceived uint64, writeMax int) error {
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
	for _, m := range s.unacked {
		if m.id > lastReceived && len(m.payload) > writeMax {
			return &heldTooLargeError{size: len(m.payload), limit: writeMax}
		}
	}
	return nil
}

// attach makes c the session's connection. lastReceived is the client's
// acknowledgement and writeMax its frame limit. It returns the connection
// c replaces, if any, and the server's last received ID. It changes
// nothing when the session cannot be resumed this way.
func (s *session) attach(c *conn, lastReceived uint64, writeMax int) (*conn, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkResumeLocked(lastReceived, writeMax); err != nil {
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
	s.pinged, s.dropped = false, false
	s.writeMax = writeMax
	s.lastTouch = time.Now() // the handshake has just set the token's time to live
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
	s.startExpiryLocked()
	s.mu.Unlock()
	s.srv.touchToken(s.id, s.srv.cfg.ResumeWindow)
}

// startExpiryLocked ends the session when the resume window closes
// before a client attaches.
func (s *session) startExpiryLocked() {
	s.expiry = time.AfterFunc(s.srv.cfg.ResumeWindow, s.expire)
}

// expire ends the session when its resume window closes while detached.
func (s *session) expire() {
	if !s.srv.enter() {
		return // shutting down; the session is saved instead
	}
	defer s.srv.wg.Done()
	s.mu.Lock()
	if s.conn != nil || s.ended {
		s.mu.Unlock()
		return
	}
	s.endLocked()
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
	if c, ok := s.markEnded(from); ok {
		s.finishEnd(c, reason)
	}
}

// markEnded is the first half of endFrom: the session takes no more
// messages and lets go of the ones it holds. It returns the connection the
// session had, for finishEnd, or reports false when there is nothing to
// end.
func (s *session) markEnded(from *conn) (*conn, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || (from != nil && s.conn != from) {
		return nil, false
	}
	s.endLocked()
	s.unacked, s.heldBytes = nil, 0
	c := s.conn
	s.conn = nil
	if s.expiry != nil {
		s.expiry.Stop()
	}
	return c, true
}

// finishEnd is the second half of endFrom, for the session's former
// connection c, if any.
func (s *session) finishEnd(c *conn, reason string) {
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

// stop ends the session's in-memory state at shutdown and saves it next to
// its token, so a client can resume it on the next server until the token
// expires. Messages the bus already holds for the session are taken in
// first, so none is lost. The attached connection, if any, stays attached
// so its writer can still send what the session holds before the bye; stop
// returns it. Once stop returns, the session's state is in Redis.
func (s *session) stop() *conn {
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return nil
	}
	if s.expiry != nil {
		s.expiry.Stop()
	}
	s.mu.Unlock()
	s.sub.Close()
	<-s.pumpDone

	s.mu.Lock()
	if s.ended { // the replay buffer overflowed while taking messages in
		s.mu.Unlock()
		return nil
	}
	s.endLocked()
	c := s.conn
	st := sessionState{lastSent: s.lastSent, lastRecv: s.lastRecv, held: make([][]byte, len(s.unacked)), writeMax: s.writeMax}
	for i, m := range s.unacked {
		st.held[i] = m.payload
	}
	s.mu.Unlock()
	// Save before leaving memory, so a resume racing this finds the
	// session in one place or the other.
	s.srv.saveState(s.id, st)
	s.srv.mu.Lock()
	s.srv.saved = append(s.srv.saved, s.id)
	s.srv.mu.Unlock()
	if c != nil {
		// The client is about to be dropped; its resume window starts now.
		s.srv.touchToken(s.id, s.srv.cfg.ResumeWindow)
	}
	s.release(false)
	return c
}

// restoreStateLocked loads state saved by a stopped session into s, which
// is new and detached. s.mu is held.
func (s *session) restoreStateLocked(st sessionState) {
	s.lastSent = st.lastSent
	s.lastRecv = st.lastRecv
	first := st.lastSent - uint64(len(st.held)) + 1
	for i, p := range st.held {
		s.unacked = append(s.unacked, sent{id: first + uint64(i), payload: p})
		s.holdLocked(len(p))
	}
}

// release frees what the session holds outside itself. deleteToken means
// the session has ended for good, rather than being saved at shutdown.
func (s *session) release(deleteToken bool) {
	s.srv.removeSession(s)
	s.sub.Close()
	if deleteToken {
		s.srv.deleteToken(s.id)
		if s.srv.cfg.SessionEnded != nil {
			s.srv.cfg.SessionEnded(s.id)
		}
	}
}
