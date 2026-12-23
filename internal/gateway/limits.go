package gateway

import (
	"cmp"
	"context"
	"errors"
	"math"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
)

// takeSlot counts one more client connection, or reports false when
// Config.MaxConns are open. A caller that gets true calls freeSlot once
// the connection has closed.
func (s *Server) takeSlot() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.slots >= s.cfg.MaxConns {
		return false
	}
	s.slots++
	return true
}

func (s *Server) freeSlot() {
	s.mu.Lock()
	s.slots--
	s.mu.Unlock()
}

// spareHTTPConns is how many raw connections the WebSocket listener holds
// beyond the client connections the server serves, so a full server still
// answers health checks and refuses upgrades with a status.
const spareHTTPConns = 64

// limitListener holds at most limit connections at once and closes any
// more as they come.
type limitListener struct {
	net.Listener
	limit int64
	open  atomic.Int64
}

// newLimitListener wraps the WebSocket listener of a server that serves
// maxConns connections.
func newLimitListener(ln net.Listener, maxConns int) *limitListener {
	limit := int64(math.MaxInt64)
	if int64(maxConns) < limit-spareHTTPConns {
		limit = int64(maxConns) + spareHTTPConns
	}
	return &limitListener{Listener: ln, limit: limit}
}

func (l *limitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil, err
			}
			return nil, retryError{err}
		}
		if l.open.Add(1) > l.limit {
			l.open.Add(-1)
			_ = c.Close()
			continue
		}
		return &limitConn{Conn: c, release: sync.OnceFunc(func() { l.open.Add(-1) })}, nil
	}
}

// limitConn gives its place back when it closes.
type limitConn struct {
	net.Conn
	release func()
}

func (c *limitConn) Close() error {
	defer c.release()
	return c.Conn.Close()
}

// retryError is an accept error that net/http waits out and tries again,
// instead of ending the server. Left alone it does so only for some of the
// errors a machine short of descriptors or memory gives.
type retryError struct{ error }

func (e retryError) Unwrap() error { return e.error }
func (retryError) Timeout() bool   { return false }
func (retryError) Temporary() bool { return true }

// bucket is a token bucket: it fills at rate tokens a second, up to burst.
type bucket struct {
	rate, burst float64
	tokens      float64
	last        time.Time
}

func newBucket(rate, burst float64) bucket {
	return bucket{rate: rate, burst: burst, tokens: burst}
}

func (b *bucket) fill(now time.Time) {
	if !b.last.IsZero() {
		b.tokens = min(b.burst, b.tokens+b.rate*now.Sub(b.last).Seconds())
	}
	b.last = now
}

// debt returns how long the bucket needs to fill back up to zero.
func (b *bucket) debt() time.Duration {
	if b.tokens >= 0 {
		return 0
	}
	return time.Duration(-b.tokens / b.rate * float64(time.Second))
}

// pacer holds one sender to Config.MessageRate and Config.ByteRate. It is
// not safe for concurrent use.
type pacer struct {
	messages, bytes bucket
}

func (c Config) newPacer() pacer {
	var p pacer
	if c.MessageRate > 0 {
		p.messages = newBucket(float64(c.MessageRate), 2*float64(c.MessageRate))
	}
	if c.ByteRate > 0 {
		p.bytes = newBucket(float64(c.ByteRate), max(4*float64(c.ByteRate), float64(c.MaxFrame)))
	}
	return p
}

// take charges one message of size bytes, whatever is left, and returns
// how long to wait before handling it.
func (p *pacer) take(now time.Time, size int) time.Duration {
	var wait time.Duration
	if p.messages.rate > 0 {
		p.messages.fill(now)
		p.messages.tokens--
		wait = p.messages.debt()
	}
	if p.bytes.rate > 0 {
		p.bytes.fill(now)
		p.bytes.tokens -= float64(size)
		wait = max(wait, p.bytes.debt())
	}
	return wait
}

// recovered reports whether a quarter of each burst is available again.
func (p *pacer) recovered() bool {
	return p.messages.tokens >= p.messages.burst/4 && p.bytes.tokens >= p.bytes.burst/4
}

// giveBack takes back the charge of one message of size bytes.
func (p *pacer) giveBack(size int) {
	p.messages.tokens++
	p.bytes.tokens += float64(size)
}

// excessFactor is how many times its rates a client may send while its
// messages are refused. That is fast enough to reach the acknowledgements
// waiting behind them before the session's replay buffer fills up, and it
// still bounds what reading them costs.
const excessFactor = 10

// newExcessPacer returns the pacer for messages that are refused, and for
// the bytes of a WebSocket connection.
func (c Config) newExcessPacer() pacer {
	c.MessageRate = scaleRate(c.MessageRate)
	c.ByteRate = scaleRate(c.ByteRate)
	return c.newPacer()
}

func scaleRate(rate int) int {
	if rate > math.MaxInt/excessFactor {
		return rate
	}
	return rate * excessFactor
}

// allow charges one message of size bytes if there is enough left for it,
// and reports whether there was.
func (p *pacer) allow(now time.Time, size int) bool {
	p.messages.fill(now)
	p.bytes.fill(now)
	if (p.messages.rate > 0 && p.messages.tokens < 1) || (p.bytes.rate > 0 && p.bytes.tokens < float64(size)) {
		return false
	}
	p.messages.tokens--
	p.bytes.tokens -= float64(size)
	return true
}

// pacedConn holds the bytes read from a WebSocket connection to a rate,
// whatever they are. A client can send frames without end that never make
// up a message, such as empty fragments, so counting messages is not
// enough.
type pacedConn struct {
	net.Conn
	ctx    context.Context // ends when the connection closes
	cancel context.CancelFunc
	bytes  bucket // no limit when its rate is 0; only the reading goroutine uses it
}

func (c *pacedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if c.bytes.rate > 0 {
		c.bytes.fill(time.Now())
		c.bytes.tokens -= float64(n)
		pause(c.ctx, c.bytes.debt())
	}
	return n, err
}

func (c *pacedConn) Close() error {
	c.cancel()
	return c.Conn.Close()
}

// pause waits for d and reports true, or false as soon as ctx ends.
func pause(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// logLimit spaces out a log line that clients can cause at will.
type logLimit struct {
	mu   sync.Mutex
	last time.Time
}

// allow reports whether every has passed since it last reported true.
func (l *logLimit) allow(now time.Time, every time.Duration) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.last.IsZero() && now.Sub(l.last) < every {
		return false
	}
	l.last = now
	return true
}

// A session that holds this many messages or bytes unacknowledged, or a
// quarter of its replay limits if that is less, asks its client for an
// acknowledgement.
const (
	askAckMessages = 128
	askAckBytes    = 32 << 10
)

// A session that holds this many messages or bytes unacknowledged, or half
// of its replay limits if that is less, gets no unreliable messages over
// its connection.
const (
	behindMessages = 512
	behindBytes    = 128 << 10
)

// holdsLocked reports whether the session holds at least the given number
// of messages or bytes unacknowledged. s.mu is held.
func (s *session) holdsLocked(messages, bytes int) bool {
	return len(s.unacked) >= messages || s.heldBytes >= bytes
}

// askAck reports whether c should ping its client now, because the session
// holds much that is not acknowledged and no ping is waiting for an
// answer, and records the ping when it should.
func (s *session) askAck(c *conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := &s.srv.cfg
	if s.conn != c || s.pinged ||
		!s.holdsLocked(max(1, min(askAckMessages, cfg.ReplayLimit/4)), min(askAckBytes, cfg.ReplayBytes/4)) {
		return false
	}
	s.pinged = true
	return true
}

// behind reports whether an unreliable message should be dropped rather
// than sent over the connection: the client is away, or it is so far
// behind that the message would be old when it arrives. What the client
// has acknowledged measures the whole path to it, with any proxy between.
func (s *session) behind() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := &s.srv.cfg
	return s.conn == nil ||
		s.holdsLocked(max(1, min(behindMessages, cfg.ReplayLimit/2)), min(behindBytes, cfg.ReplayBytes/2))
}

// starved reports whether the session suffers because c's client is not
// acknowledging: messages to it are being dropped, or its replay buffer is
// filling up. The byte limit leaves room for the answers to large requests
// that a client sent all at once.
func (s *session) starved(c *conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := &s.srv.cfg
	return s.conn == c && (s.dropped || s.holdsLocked(max(1, cfg.ReplayLimit/2), cfg.ReplayBytes/8*7))
}

// noteDropped records that a message was dropped because the client is
// behind, until it next acknowledges.
func (s *session) noteDropped() {
	s.mu.Lock()
	s.dropped = true
	s.mu.Unlock()
}

// overHalf reports whether the session holds more than half of what it may
// keep unacknowledged.
func (s *session) overHalf() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := &s.srv.cfg
	return s.holdsLocked(cfg.ReplayLimit/2+1, cfg.ReplayBytes/2+1)
}

// isRelay reports whether m passes on something another client sent. Games
// cannot use these names, so the name tells.
func isRelay(m protocol.Message) bool {
	if m.Kind != protocol.KindMessage {
		return false
	}
	switch m.Name {
	case contract.ClientUserMessage, contract.ClientRoomMessage,
		contract.ClientRoomVarsChanged, contract.ClientUserVarsChanged:
		return true
	}
	return false
}

// trimReplay ends sessions while together they hold more than
// Config.ReplayMemory, those that hold the most first, until a tenth of it
// is free. A client that is away does not end before one that holds more:
// clients that never acknowledge could otherwise end the sessions of
// players who are only reconnecting. Only one goroutine does this at a
// time; the others go on.
func (s *Server) trimReplay() {
	limit := int64(s.cfg.ReplayMemory)
	// The total is checked again after the lock is given up, because a
	// goroutine that found the lock taken leaves its own excess to this one.
	for s.replayHeld.Load() > limit && s.trimMu.TryLock() {
		ended := s.endLargest(limit - limit/10)
		s.trimMu.Unlock()
		if len(ended) == 0 {
			return // what is left belongs to sessions still being added
		}
		s.cfg.Logger.Warn("sessions end: together they hold too much for replay",
			"ended", len(ended), "limit", limit)
		// The memory is free by now. What follows calls Redis for each
		// session, so it does not hold up the one that is sending.
		finish := func() {
			for _, e := range ended {
				e.sess.finishEnd(e.conn, "overflow")
			}
		}
		if !s.goTracked(finish) {
			finish()
		}
	}
}

// endedSession is a session marked as ended whose end is not finished.
type endedSession struct {
	sess *session
	conn *conn // the connection it had, or nil
}

// endLargest marks sessions as ended in the order trimReplay documents
// until all hold less than target bytes. s.trimMu is held.
func (s *Server) endLargest(target int64) []endedSession {
	type candidate struct {
		sess     *session
		attached bool
		held     int
	}
	s.mu.Lock()
	all := make([]candidate, 0, len(s.sessions))
	for _, ss := range s.sessions {
		all = append(all, candidate{sess: ss})
	}
	s.mu.Unlock()
	for i := range all {
		c := &all[i]
		c.sess.mu.Lock()
		c.attached, c.held = c.sess.conn != nil, c.sess.heldBytes
		c.sess.mu.Unlock()
	}
	slices.SortFunc(all, func(a, b candidate) int {
		if c := cmp.Compare(b.held, a.held); c != 0 {
			return c
		}
		// Of two that hold the same, the one without a connection ends.
		switch {
		case a.attached == b.attached:
			return 0
		case b.attached:
			return -1
		}
		return 1
	})
	var ended []endedSession
	for _, c := range all {
		if s.replayHeld.Load() < target {
			break
		}
		if c.held == 0 {
			continue // ending it frees nothing
		}
		if conn, ok := c.sess.markEnded(nil); ok {
			ended = append(ended, endedSession{c.sess, conn})
		}
	}
	return ended
}
