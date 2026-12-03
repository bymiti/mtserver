package bus

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/goforgames/gopherserver/internal/protocol"
)

// Address names one receiver on the bus: a room, a game, a client session
// or the server itself. Its text form, such as "room/42", is what a networked bus would
// carry.
type Address string

// Address kinds, the part of an address before the slash.
const (
	kindRoom    = "room"
	kindGame    = "game"
	kindSession = "session"
)

// Room returns the address of the room with the given ID.
func Room(id uint64) Address { return Address(kindRoom + "/" + strconv.FormatUint(id, 10)) }

// Game returns the address of the game with the given ID.
func Game(id uint64) Address { return Address(kindGame + "/" + strconv.FormatUint(id, 10)) }

// Server is the address of the server itself, which answers the requests
// clients send with no room or game target.
const Server Address = "server"

// Session returns the address of the client session with the given ID. A
// player is reached through the session it is connected with.
func Session(id string) Address { return Address(kindSession + "/" + id) }

// SessionID returns the session ID a session address names.
func (a Address) SessionID() (string, bool) {
	id, ok := strings.CutPrefix(string(a), kindSession+"/")
	return id, ok && id != ""
}

// RoomID returns the room ID a room address names.
func (a Address) RoomID() (uint64, bool) { return a.number(kindRoom) }

// GameID returns the game ID a game address names.
func (a Address) GameID() (uint64, bool) { return a.number(kindGame) }

func (a Address) number(kind string) (uint64, bool) {
	s, ok := strings.CutPrefix(string(a), kind+"/")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil && n != 0
}

// Envelope is one message on the bus.
//
// Message keeps the protocol's envelope fields, except that a sender leaves
// ID at 0: the gateway numbers each message as it enters a client session.
// The body is shared, not copied, so neither side changes it after Publish.
type Envelope struct {
	From    Address
	To      Address
	Message protocol.Message
	// Unreliable marks a one-way message that may be lost: Publish drops
	// it rather than wait for room, and a client session sends it over
	// its datagram transport when it has one.
	Unreliable bool
}

// Errors returned by a Bus.
var (
	// ErrNoRoute reports that nothing is subscribed to the address.
	ErrNoRoute = errors.New("bus: no route to address")
	// ErrAddressInUse reports a second subscription to one address.
	ErrAddressInUse = errors.New("bus: address already subscribed")
	// ErrClosed reports that the receiver closed while a message waited.
	ErrClosed = errors.New("bus: subscription closed")
	// ErrDropped reports an unreliable envelope dropped because the
	// subscriber's buffer was full.
	ErrDropped = errors.New("bus: unreliable envelope dropped")
)

// Bus delivers envelopes to the one subscriber of their To address, in the
// order each publisher sent them.
type Bus interface {
	// Publish delivers e to its address. It waits while the subscriber's
	// buffer is full, until ctx ends, and fails with ErrNoRoute when nothing
	// is subscribed. An unreliable envelope never waits: with the buffer
	// full it fails at once with ErrDropped.
	Publish(ctx context.Context, e Envelope) error
	// Subscribe receives every envelope sent to addr, buffering up to
	// buffer envelopes. Only one subscription per address exists at a time.
	Subscribe(addr Address, buffer int) (Subscription, error)
}

// Subscription receives the envelopes sent to one address.
type Subscription interface {
	Address() Address
	// C delivers the envelopes. It is closed once Close has returned.
	C() <-chan Envelope
	// Close stops delivery and frees the address. Publishers waiting on a
	// full buffer fail with ErrClosed. It is safe to call more than once.
	Close()
}
