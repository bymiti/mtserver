package router

import (
	"context"
	"errors"
	"fmt"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/protocol"
)

// ErrNotFound reports a target that nothing on the bus answers for.
var ErrNotFound = errors.New("router: target not found")

// Router moves messages between client sessions and rooms or games over
// the bus.
type Router struct {
	bus bus.Bus
}

// New returns a router that sends over b.
func New(b bus.Bus) *Router {
	return &Router{bus: b}
}

// TargetAddress returns the bus address of a target: a room, a game, or
// the server itself for a target of type none.
func TargetAddress(t protocol.Target) (bus.Address, bool) {
	switch {
	case t.Type == protocol.TargetNone:
		return bus.Server, true
	case t.ID == 0:
		return "", false
	case t.Type == protocol.TargetRoom:
		return bus.Room(t.ID), true
	case t.Type == protocol.TargetGame:
		return bus.Game(t.ID), true
	}
	return "", false
}

// AddressTarget returns the protocol target for a room, game or server
// address.
func AddressTarget(a bus.Address) (protocol.Target, bool) {
	if a == bus.Server {
		return protocol.Target{}, true
	}
	if id, ok := a.RoomID(); ok {
		return protocol.Target{Type: protocol.TargetRoom, ID: id}, true
	}
	if id, ok := a.GameID(); ok {
		return protocol.Target{Type: protocol.TargetGame, ID: id}, true
	}
	return protocol.Target{}, false
}

// FromClient delivers a session message from a client to the room, game
// or server its target names. It fails with ErrNotFound when nothing
// answers for it.
func (r *Router) FromClient(ctx context.Context, sessionID string, m protocol.Message) error {
	return r.fromClient(ctx, sessionID, m, false)
}

// FromClientUnreliable delivers a one-way message a client sent in a
// datagram, as FromClient does, except that it never waits: a receiver
// whose buffer is full drops it with bus.ErrDropped.
func (r *Router) FromClientUnreliable(sessionID string, m protocol.Message) error {
	return r.fromClient(context.Background(), sessionID, m, true)
}

func (r *Router) fromClient(ctx context.Context, sessionID string, m protocol.Message, unreliable bool) error {
	to, ok := TargetAddress(m.Target)
	if !ok {
		return fmt.Errorf("%w: target %+v", ErrNotFound, m.Target)
	}
	err := r.bus.Publish(ctx, bus.Envelope{From: bus.Session(sessionID), To: to, Message: m, Unreliable: unreliable})
	if errors.Is(err, bus.ErrNoRoute) {
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	}
	return err
}

// ToClient delivers m from the room, game or server at from to a client
// session.
// The message's target becomes its source, as the protocol defines for
// messages to a client, and its ID is left for the gateway to assign. It
// fails with ErrNotFound when the session is gone.
func (r *Router) ToClient(ctx context.Context, from bus.Address, sessionID string, m protocol.Message) error {
	return r.toClient(ctx, from, sessionID, m, false)
}

// ToClientUnreliable delivers a one-way message as ToClient does, marked
// unreliable: the session sends it in a datagram when its client has
// bound one, and a session whose buffer is full drops it at once with
// bus.ErrDropped instead of waiting.
func (r *Router) ToClientUnreliable(from bus.Address, sessionID string, m protocol.Message) error {
	return r.toClient(context.Background(), from, sessionID, m, true)
}

func (r *Router) toClient(ctx context.Context, from bus.Address, sessionID string, m protocol.Message, unreliable bool) error {
	src, ok := AddressTarget(from)
	if !ok {
		return fmt.Errorf("router: %q is not a room, game or the server", from)
	}
	m.Target = src
	m.ID = 0
	err := r.bus.Publish(ctx, bus.Envelope{From: from, To: bus.Session(sessionID), Message: m, Unreliable: unreliable})
	if errors.Is(err, bus.ErrNoRoute) {
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	}
	return err
}

// Reply answers request e, received by the room or game at e.To, with body.
func (r *Router) Reply(ctx context.Context, e bus.Envelope, body any) error {
	return r.answer(ctx, e, protocol.Message{Kind: protocol.KindReply, ReplyTo: e.Message.ID, Body: body})
}

// ReplyError answers request e with an error.
func (r *Router) ReplyError(ctx context.Context, e bus.Envelope, code protocol.Code, text string) error {
	return r.ReplyErrorBody(ctx, e, protocol.ErrorBody{Code: code, Text: text})
}

// ReplyErrorBody answers request e with the error eb.
func (r *Router) ReplyErrorBody(ctx context.Context, e bus.Envelope, eb protocol.ErrorBody) error {
	return r.answer(ctx, e, protocol.Message{Kind: protocol.KindError, ReplyTo: e.Message.ID, Body: eb.Body()})
}

func (r *Router) answer(ctx context.Context, e bus.Envelope, m protocol.Message) error {
	sid, ok := e.From.SessionID()
	if !ok {
		return fmt.Errorf("router: %q is not a client session", e.From)
	}
	return r.ToClient(ctx, e.To, sid, m)
}
