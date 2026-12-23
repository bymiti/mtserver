// Package transport carries protocol frames over TCP streams and WebSocket
// connections behind one interface, so the gateway and clients handle both
// the same way. docs/protocol.md, "Transports", defines the framing.
package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/bymiti/mtserver/pkg/wire"
)

// Conn sends and receives frame payloads. One goroutine may read while
// another writes; concurrent reads, or concurrent writes, are not allowed.
type Conn interface {
	// Read returns the payload of the next frame, decompressed if needed. A
	// frame over the read limit fails with wire.ErrFrameTooLarge; on a
	// WebSocket the peer has then been sent close status 1009, and nothing
	// more can be written.
	// When ctx ends first the read fails and the connection may be closed.
	Read(ctx context.Context) ([]byte, error)
	// WireSize returns the payload size of the frame the last Read
	// returned, before decompression. Only the reading goroutine calls it.
	WireSize() int
	// Write sends one frame holding payload.
	Write(ctx context.Context, payload []byte) error
	// SetLimits sets the largest frame payload this side accepts (readMax)
	// and the largest the peer accepts (writeMax). It is called before
	// reads and writes run concurrently, after the handshake settles them.
	SetLimits(readMax, writeMax int)
	// Close drops the connection at once, without a closing handshake.
	Close() error
	// RemoteAddr names the peer, for logs.
	RemoteAddr() string
}

// ErrTextMessage reports a WebSocket text message, which the protocol does
// not allow.
var ErrTextMessage = errors.New("transport: text WebSocket message")

// stream carries frames back to back on a byte stream such as TCP.
type stream struct {
	c  net.Conn
	fr *wire.FrameReader
	fw *wire.FrameWriter
}

// NewStream returns a Conn over a byte stream, starting with the default
// frame limits.
func NewStream(c net.Conn) Conn {
	return &stream{c: c, fr: wire.NewFrameReader(c, 0), fw: wire.NewFrameWriter(c, 0)}
}

// withDeadline applies ctx's deadline through set and makes ctx's
// cancellation interrupt the pending call. The returned function undoes both.
func withDeadline(ctx context.Context, set func(time.Time) error) func() {
	d, _ := ctx.Deadline()
	_ = set(d)
	stop := context.AfterFunc(ctx, func() { _ = set(time.Unix(1, 0)) })
	return func() {
		stop()
		_ = set(time.Time{})
	}
}

func (s *stream) Read(ctx context.Context) ([]byte, error) {
	defer withDeadline(ctx, s.c.SetReadDeadline)()
	return s.fr.ReadFrame()
}

func (s *stream) WireSize() int { return s.fr.WireSize() }

func (s *stream) Write(ctx context.Context, payload []byte) error {
	defer withDeadline(ctx, s.c.SetWriteDeadline)()
	return s.fw.WriteFrame(payload)
}

func (s *stream) SetLimits(readMax, writeMax int) {
	s.fr.SetMaxSize(readMax)
	s.fw.SetMaxSize(writeMax)
}

func (s *stream) Close() error       { return s.c.Close() }
func (s *stream) RemoteAddr() string { return s.c.RemoteAddr().String() }

// webSocket carries one frame, header included, per binary message.
type webSocket struct {
	c      *websocket.Conn
	remote string
	size   int // see WireSize; only the reading goroutine uses it

	mu      sync.Mutex // guards readMax against SetLimits
	readMax int
	fw      *wire.FrameWriter
}

// NewWebSocket returns a Conn over an established WebSocket connection,
// starting with the default frame limits. remote names the peer for logs.
func NewWebSocket(c *websocket.Conn, remote string) Conn {
	ws := &webSocket{c: c, remote: remote, fw: wire.NewFrameWriter(nil, 0)}
	ws.SetLimits(wire.DefaultMaxFrame, wire.DefaultMaxFrame)
	return ws
}

func (w *webSocket) Read(ctx context.Context) ([]byte, error) {
	typ, b, err := w.c.Read(ctx)
	if errors.Is(err, websocket.ErrMessageTooBig) {
		return nil, fmt.Errorf("%w: %w", wire.ErrFrameTooLarge, err)
	}
	if err != nil {
		return nil, err
	}
	if typ != websocket.MessageBinary {
		return nil, fmt.Errorf("%w: %w", wire.ErrMalformed, ErrTextMessage)
	}
	w.size = max(len(b)-wire.HeaderSize, 0)
	w.mu.Lock()
	limit := w.readMax
	w.mu.Unlock()
	return wire.ParseFrame(b, limit)
}

func (w *webSocket) WireSize() int { return w.size }

func (w *webSocket) Write(ctx context.Context, payload []byte) error {
	frame, err := w.fw.AppendFrame(nil, payload)
	if err != nil {
		return err
	}
	return w.c.Write(ctx, websocket.MessageBinary, frame)
}

func (w *webSocket) SetLimits(readMax, writeMax int) {
	w.mu.Lock()
	w.readMax = readMax
	w.mu.Unlock()
	// A WebSocket message holds the frame header too, so allow for it. The
	// frame length is checked against readMax when the frame is parsed.
	w.c.SetReadLimit(int64(readMax) + wire.HeaderSize)
	w.fw.SetMaxSize(writeMax)
}

func (w *webSocket) Close() error       { return w.c.CloseNow() }
func (w *webSocket) RemoteAddr() string { return w.remote }
