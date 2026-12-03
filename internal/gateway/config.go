package gateway

import (
	"errors"
	"log/slog"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// Defaults for Config fields left at zero.
const (
	DefaultHeartbeat        = 15 * time.Second
	DefaultResumeWindow     = 60 * time.Second
	DefaultHandshakeTimeout = 10 * time.Second
	DefaultWriteTimeout     = 10 * time.Second
	DefaultShutdownTimeout  = 10 * time.Second
	DefaultReplayLimit      = 4096
	DefaultReplayBytes      = wire.MaxFrameLimit
	DefaultSessionBuffer    = 256
)

// missedHeartbeats is how many heartbeat intervals pass without a frame
// from the client before its connection counts as dropped.
const missedHeartbeats = 3

// Config configures a Server.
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
	if c.MaxFrame == 0 {
		c.MaxFrame = wire.DefaultMaxFrame
	}
	if c.MaxFrame < wire.MinFrameLimit || c.MaxFrame > wire.MaxFrameLimit {
		return c, errors.New("gateway: Config.MaxFrame is outside the protocol's frame limits")
	}
	setDefault(&c.Heartbeat, DefaultHeartbeat)
	setDefault(&c.ResumeWindow, DefaultResumeWindow)
	setDefault(&c.HandshakeTimeout, DefaultHandshakeTimeout)
	setDefault(&c.WriteTimeout, DefaultWriteTimeout)
	setDefault(&c.ShutdownTimeout, DefaultShutdownTimeout)
	setDefault(&c.ReplayLimit, DefaultReplayLimit)
	setDefault(&c.ReplayBytes, DefaultReplayBytes)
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

// readTimeout is how long a connection may stay silent.
func (c Config) readTimeout() time.Duration { return missedHeartbeats * c.Heartbeat }

// attachedTTL is the token lifetime while a client is connected. The
// connection resets it at most once per heartbeat interval, so it lasts
// that interval plus the latest a drop can be noticed plus the resume
// window.
func (c Config) attachedTTL() time.Duration { return c.Heartbeat + c.readTimeout() + c.ResumeWindow }
