// Package testclient is a small protocol client for tests. It opens and
// resumes sessions over TCP or WebSocket, numbers and replays its own
// session messages, and acknowledges the server's. It runs no goroutines:
// every call reads or writes on the caller's goroutine, and Next answers
// the server's pings. Calls are not safe to make concurrently, except that
// one goroutine may Ping while another waits in Next.
package testclient

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/coder/websocket"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/transport"
	"github.com/bymiti/mtserver/pkg/wire"
)

// Name is the client name sent in hello.
const Name = "mtserver-testclient"

// Dial opens a new transport connection to the server.
type Dial func(ctx context.Context) (transport.Conn, error)

// TCP dials the server's TCP listener at addr.
func TCP(addr string) Dial {
	return func(ctx context.Context) (transport.Conn, error) {
		var d net.Dialer
		c, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		return transport.NewStream(c), nil
	}
}

// WebSocket dials the server's WebSocket endpoint at url, such as
// ws://127.0.0.1:7301/.
func WebSocket(url string) Dial {
	return func(ctx context.Context) (transport.Conn, error) {
		// A transport of its own, closed after the upgrade, leaves no idle
		// HTTP connections or their goroutines behind.
		tr := &http.Transport{}
		defer tr.CloseIdleConnections()
		c, resp, err := websocket.Dial(ctx, url, &websocket.DialOptions{HTTPClient: &http.Client{Transport: tr}})
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close() // the connection does not use it
		}
		if err != nil {
			return nil, err
		}
		return transport.NewWebSocket(c, url), nil
	}
}

// ServerError is an error message from the server that ended a handshake.
type ServerError struct {
	protocol.ErrorBody
}

func (e *ServerError) Error() string { return "server: " + e.ErrorBody.Error() }

// Client is one protocol session seen from the client side.
type Client struct {
	dial    Dial
	conn    transport.Conn
	welcome protocol.Welcome

	lastSent uint64 // ID of the last session message sent
	// lastRecv is the ID of the last session message received. It is
	// read and set atomically, so that Ping can read it while Next sets it.
	lastRecv uint64
	unacked  []protocol.Message // sent messages the server has not acknowledged
	queue    []protocol.Message // messages read ahead by Call
}

// Connect opens a connection and starts a new session with hello.
func Connect(ctx context.Context, dial Dial) (*Client, error) {
	c := &Client{dial: dial}
	hello, err := protocol.Hello{Versions: protocol.SupportedVersions, MaxFrame: wire.DefaultMaxFrame, Client: Name}.Message()
	if err != nil {
		return nil, err
	}
	reply, err := c.open(ctx, hello)
	if err != nil {
		return nil, err
	}
	w, err := protocol.ParseWelcome(reply)
	if err != nil {
		_ = c.conn.Close()
		return nil, err
	}
	c.welcome = w
	c.conn.SetLimits(wire.DefaultMaxFrame, int(w.MaxFrame))
	return c, nil
}

// open dials, sends the first message and returns the server's answer,
// failing with a *ServerError when the server refused.
func (c *Client) open(ctx context.Context, first protocol.Message) (protocol.Message, error) {
	conn, err := c.dial(ctx)
	if err != nil {
		return protocol.Message{}, err
	}
	reply, err := exchange(ctx, conn, first)
	if err != nil {
		_ = conn.Close()
		return protocol.Message{}, err
	}
	c.conn = &lockedConn{Conn: conn}
	return reply, nil
}

// lockedConn takes one write at a time, since Next may answer a ping while
// another goroutine sends one.
type lockedConn struct {
	transport.Conn
	mu sync.Mutex
}

func (c *lockedConn) Write(ctx context.Context, payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.Write(ctx, payload)
}

func exchange(ctx context.Context, conn transport.Conn, first protocol.Message) (protocol.Message, error) {
	if err := writeMessage(ctx, conn, first); err != nil {
		return protocol.Message{}, err
	}
	reply, err := readMessage(ctx, conn)
	if err != nil {
		return protocol.Message{}, err
	}
	if reply.Kind == protocol.KindError {
		body, err := protocol.ParseError(reply)
		if err != nil {
			return protocol.Message{}, err
		}
		return protocol.Message{}, &ServerError{body}
	}
	return reply, nil
}

func writeMessage(ctx context.Context, conn transport.Conn, m protocol.Message) error {
	p, err := m.Marshal()
	if err != nil {
		return err
	}
	return conn.Write(ctx, p)
}

func readMessage(ctx context.Context, conn transport.Conn) (protocol.Message, error) {
	p, err := conn.Read(ctx)
	if err != nil {
		return protocol.Message{}, err
	}
	return protocol.Unmarshal(p)
}

// Session returns the session ID.
func (c *Client) Session() string { return c.welcome.Session }

// Token returns the current resume token.
func (c *Client) Token() []byte { return c.welcome.Token }

// Welcome returns the settings from the last welcome or resumed.
func (c *Client) Welcome() protocol.Welcome { return c.welcome }

// LastReceived returns the ID of the last session message received.
func (c *Client) LastReceived() uint64 { return atomic.LoadUint64(&c.lastRecv) }

// LastSent returns the ID of the last session message sent.
func (c *Client) LastSent() uint64 { return c.lastSent }

// Drop closes the connection without a bye, as a lost network would. The
// session can then be resumed.
func (c *Client) Drop() error { return c.conn.Close() }

// Resume opens a new connection and resumes the session, then resends
// every session message the server has not received.
func (c *Client) Resume(ctx context.Context) (protocol.Resumed, error) {
	return c.ResumeWith(ctx, c.welcome.Token)
}

// ResumeOn resumes the session through dial, such as another server that
// took over, and keeps using dial for later resumes.
func (c *Client) ResumeOn(ctx context.Context, dial Dial) (protocol.Resumed, error) {
	c.dial = dial
	return c.Resume(ctx)
}

// ResumeWith resumes with the given token instead of the current one.
func (c *Client) ResumeWith(ctx context.Context, token []byte) (protocol.Resumed, error) {
	msg, err := protocol.Resume{
		Versions: protocol.SupportedVersions, MaxFrame: wire.DefaultMaxFrame,
		Session: c.welcome.Session, Token: token, LastReceived: atomic.LoadUint64(&c.lastRecv),
	}.Message()
	if err != nil {
		return protocol.Resumed{}, err
	}
	reply, err := c.open(ctx, msg)
	if err != nil {
		return protocol.Resumed{}, err
	}
	r, err := protocol.ParseResumed(reply)
	if err != nil {
		_ = c.conn.Close()
		return protocol.Resumed{}, err
	}
	if r.Session != c.welcome.Session {
		_ = c.conn.Close()
		return protocol.Resumed{}, fmt.Errorf("resumed session %q, want %q", r.Session, c.welcome.Session)
	}
	c.welcome = r.Welcome
	c.conn.SetLimits(wire.DefaultMaxFrame, int(r.MaxFrame))
	c.acknowledged(r.LastReceived)
	for _, m := range c.unacked {
		if err := writeMessage(ctx, c.conn, m); err != nil {
			return r, err
		}
	}
	return r, nil
}

func (c *Client) acknowledged(lastReceived uint64) {
	n := 0
	for n < len(c.unacked) && c.unacked[n].ID <= lastReceived {
		n++
	}
	c.unacked = c.unacked[n:]
}

// send numbers and sends a session message.
func (c *Client) send(ctx context.Context, m protocol.Message) (uint64, error) {
	m.ID = c.lastSent + 1
	if err := m.Validate(); err != nil {
		return 0, err
	}
	c.lastSent = m.ID
	c.unacked = append(c.unacked, m)
	return m.ID, writeMessage(ctx, c.conn, m)
}

// Request sends a request and returns its ID. A write failure still keeps
// the request for replay on resume.
func (c *Client) Request(ctx context.Context, target protocol.Target, name string, body any) (uint64, error) {
	return c.send(ctx, protocol.Message{Kind: protocol.KindRequest, Target: target, Name: name, Body: body})
}

// Message sends a one-way message and returns its ID.
func (c *Client) Message(ctx context.Context, target protocol.Target, name string, body any) (uint64, error) {
	return c.send(ctx, protocol.Message{Kind: protocol.KindMessage, Target: target, Name: name, Body: body})
}

// Ping sends a ping that acknowledges every message received so far.
func (c *Client) Ping(ctx context.Context) error {
	return writeMessage(ctx, c.conn, protocol.Heartbeat{LastReceived: atomic.LoadUint64(&c.lastRecv)}.Ping())
}

// SendRaw sends m as it is, without numbering or keeping it for replay.
// Tests use it for control messages the client has no method for.
func (c *Client) SendRaw(ctx context.Context, m protocol.Message) error {
	return writeMessage(ctx, c.conn, m)
}

// Bye ends the session and closes the connection.
func (c *Client) Bye(ctx context.Context) error {
	bye, err := protocol.Bye{}.Message()
	if err == nil {
		err = writeMessage(ctx, c.conn, bye)
	}
	return errors.Join(err, c.conn.Close())
}

// ErrOutOfOrder reports a session message whose ID is not the next one.
var ErrOutOfOrder = errors.New("testclient: session message out of order")

// Next returns the next message from the server, after any read ahead by
// Call. It checks session message numbering, applies the acknowledgements
// heartbeats carry and answers a ping before returning it. When ctx ends
// the connection may be closed.
func (c *Client) Next(ctx context.Context) (protocol.Message, error) {
	if len(c.queue) > 0 {
		m := c.queue[0]
		c.queue = c.queue[1:]
		return m, nil
	}
	m, err := readMessage(ctx, c.conn)
	if err != nil {
		return m, err
	}
	switch {
	case !m.Kind.Control() && m.ID != 0:
		if want := atomic.LoadUint64(&c.lastRecv) + 1; m.ID != want {
			return m, fmt.Errorf("%w: got ID %d, want %d", ErrOutOfOrder, m.ID, want)
		}
		atomic.StoreUint64(&c.lastRecv, m.ID)
	case m.Kind == protocol.KindPing, m.Kind == protocol.KindPong:
		hb, err := protocol.ParseHeartbeat(m)
		if err != nil {
			return m, err
		}
		c.acknowledged(hb.LastReceived)
		if m.Kind == protocol.KindPing {
			// A failure means the connection is gone, which the next read
			// reports after anything the server still sent.
			_ = writeMessage(ctx, c.conn, protocol.Heartbeat{LastReceived: atomic.LoadUint64(&c.lastRecv)}.Pong())
		}
	}
	return m, nil
}

// NextSession returns the next session message, skipping heartbeats.
func (c *Client) NextSession(ctx context.Context) (protocol.Message, error) {
	for {
		m, err := c.Next(ctx)
		if err != nil || (m.Kind != protocol.KindPing && m.Kind != protocol.KindPong) {
			return m, err
		}
	}
}

// Call sends a request and waits for its reply or error. Other messages
// that arrive meanwhile stay queued for Next.
func (c *Client) Call(ctx context.Context, target protocol.Target, name string, body any) (protocol.Message, error) {
	id, err := c.Request(ctx, target, name, body)
	if err != nil {
		return protocol.Message{}, err
	}
	var held []protocol.Message
	defer func() { c.queue = append(held, c.queue...) }()
	for {
		m, err := c.readSkippingQueue(ctx)
		if err != nil {
			return m, err
		}
		if m.ReplyTo == id && (m.Kind == protocol.KindReply || m.Kind == protocol.KindError) {
			return m, nil
		}
		held = append(held, m)
	}
}

// readSkippingQueue reads from the connection, leaving queued messages
// where they are.
func (c *Client) readSkippingQueue(ctx context.Context) (protocol.Message, error) {
	queue := c.queue
	c.queue = nil
	defer func() { c.queue = queue }()
	return c.Next(ctx)
}
