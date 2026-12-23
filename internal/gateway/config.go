package gateway

import (
	"errors"
	"log/slog"
	"math"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/pkg/wire"
)

// Defaults for Config fields left at zero.
const (
	DefaultHeartbeat        = 15 * time.Second
	DefaultResumeWindow     = 60 * time.Second
	DefaultHandshakeTimeout = 10 * time.Second
	DefaultWriteTimeout     = 10 * time.Second
	DefaultShutdownTimeout  = 10 * time.Second
	DefaultMaxFrame         = 64 << 10
	DefaultMaxConns         = 10_000
	DefaultMaxSessions      = 20_000
	DefaultMessageRate      = 100
	DefaultByteRate         = 256 << 10
	DefaultReplayLimit      = 4096
	DefaultReplayBytes      = 4 << 20
	DefaultReplayMemory     = 512 << 20
	DefaultBusyWait         = time.Second
	DefaultSessionBuffer    = 256
)

// missedHeartbeats is how many heartbeat intervals pass without a frame
// from the client before its connection counts as dropped.
const missedHeartbeats = 3

// Config configures a Server. A field left at zero takes its default. A
// limit set to a negative value is turned off, except MaxFrame, which the
// protocol bounds.
type Config struct {
	// Bus carries messages between sessions and rooms. Required.
	Bus bus.Bus
	// Sessions keeps resume tokens. Required.
	Sessions *SessionStore
	// Logger receives connection and session events; nil means slog.Default.
	Logger *slog.Logger

	// MaxFrame is the largest frame payload the server accepts, announced
	// in the handshake.
	MaxFrame int
	// MaxConns is the most client connections served at once, over TCP and
	// WebSocket together. Over it, a TCP connection is closed at once and a
	// WebSocket upgrade gets HTTP status 503.
	MaxConns int
	// MaxSessions is the most sessions held at once, with those waiting for
	// their client to resume. Over it, a hello is answered with
	// rate_limited; a resume never is.
	MaxSessions int
	// MessageRate is how many frames a second a client may send on one
	// connection, with a burst of twice that. WebSocket pings and pongs
	// count too. The server reads a faster client more slowly. Only when the
	// client stays over the rate and its acknowledgements come so late that
	// its session suffers does it refuse messages, with rate_limited. A UDP binding has the same
	// allowance of its own, and datagrams past it are dropped.
	MessageRate int
	// ByteRate is the same for payload bytes, counted before or after
	// decompression, whichever is more,
	// with a burst of four times that, or one MaxFrame if that is more.
	ByteRate int
	// Heartbeat is the longest gap between client pings. A client silent
	// for three intervals is treated as dropped.
	Heartbeat time.Duration
	// ResumeWindow is how long a dropped session stays resumable.
	ResumeWindow time.Duration
	// HandshakeTimeout bounds the wait for a new connection's first message.
	HandshakeTimeout time.Duration
	// WriteTimeout bounds each write to a client.
	WriteTimeout time.Duration
	// ShutdownTimeout bounds how long shutdown waits for clients to receive
	// their bye before it drops them.
	ShutdownTimeout time.Duration
	// ReplayLimit is the most sent messages a session keeps unacknowledged.
	// A session that goes past it ends, since it can no longer replay every
	// message its client may have missed.
	ReplayLimit int
	// ReplayBytes is the most payload bytes a session keeps unacknowledged.
	// A session that goes past it ends like one past ReplayLimit, and a
	// single message larger than it is not sent.
	ReplayBytes int
	// ReplayMemory is the most payload bytes all sessions together keep
	// unacknowledged. Past it, the server ends the sessions that hold the
	// most until a tenth of it is free.
	ReplayMemory int
	// BusyWait is how long a client's message waits for a room or game with
	// no space left for it, before it is answered with rate_limited. When
	// negative, it waits for WriteTimeout.
	BusyWait time.Duration
	// SessionBuffer is how many bus messages wait for a session before
	// senders block.
	SessionBuffer int
	// SessionEnded, when set, is called with the ID of each session that
	// ends for good: closed by its client, expired or ended by the server.
	// A session saved at shutdown for its client to resume has not ended.
	// It must not block.
	SessionEnded func(id string)
	// WebSocketOrigins lists the browser origins, as host patterns, allowed
	// to open WebSocket connections besides the server's own host.
	WebSocketOrigins []string
}

func (c Config) withDefaults() (Config, error) {
	if c.Bus == nil || c.Sessions == nil {
		return c, errors.New("gateway: Config.Bus and Config.Sessions are required")
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	setDefault(&c.MaxFrame, DefaultMaxFrame)
	if c.MaxFrame < wire.MinFrameLimit || c.MaxFrame > wire.MaxFrameLimit {
		return c, errors.New("gateway: Config.MaxFrame is outside the protocol's frame limits")
	}
	setDefault(&c.Heartbeat, DefaultHeartbeat)
	setDefault(&c.ResumeWindow, DefaultResumeWindow)
	setDefault(&c.HandshakeTimeout, DefaultHandshakeTimeout)
	setDefault(&c.WriteTimeout, DefaultWriteTimeout)
	setDefault(&c.ShutdownTimeout, DefaultShutdownTimeout)
	setLimit(&c.MaxConns, DefaultMaxConns)
	setLimit(&c.MaxSessions, DefaultMaxSessions)
	setLimit(&c.ReplayLimit, DefaultReplayLimit)
	setLimit(&c.ReplayBytes, DefaultReplayBytes)
	setLimit(&c.ReplayMemory, DefaultReplayMemory)
	setDefault(&c.MessageRate, DefaultMessageRate)
	setDefault(&c.ByteRate, DefaultByteRate)
	setDefault(&c.BusyWait, DefaultBusyWait)
	if c.BusyWait < 0 {
		c.BusyWait = c.WriteTimeout
	}
	if c.ReplayBytes < wire.MinFrameLimit {
		return c, errors.New("gateway: Config.ReplayBytes is below the protocol's smallest frame limit")
	}
	setDefault(&c.SessionBuffer, DefaultSessionBuffer)
	return c, nil
}

func setDefault[T comparable](v *T, def T) {
	var zero T
	if *v == zero {
		*v = def
	}
}

// setLimit is setDefault for a limit that a negative value turns off, by
// making it larger than anything it is compared with.
func setLimit(v *int, def int) {
	setDefault(v, def)
	if *v < 0 {
		*v = math.MaxInt
	}
}

// readTimeout is how long a connection may stay silent.
func (c Config) readTimeout() time.Duration { return missedHeartbeats * c.Heartbeat }

// attachedTTL is the token lifetime while a client is connected. The
// connection resets it at most once per heartbeat interval, so it lasts
// that interval plus the latest a drop can be noticed plus the resume
// window.
func (c Config) attachedTTL() time.Duration { return c.Heartbeat + c.readTimeout() + c.ResumeWindow }
