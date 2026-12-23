package sdk

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
)

// host carries a game's host calls to the server. A game process reaches
// the core over its socket; another runtime can carry them its own way.
type host interface {
	// call sends a request about room id and returns the answer.
	call(ctx context.Context, room uint64, name string, body any) (any, error)
	// notify sends a one-way message about room id.
	notify(room uint64, name string, body any) error
}

// callTimeout bounds a host call that waits for an answer.
const callTimeout = 10 * time.Second

// Room is one room of a game, as its handler sees it: its ID and the host
// calls it can make. Its methods are safe to call from any goroutine.
//
// The server opens the room once Game.NewRoom has returned. Until the first
// call of the room's handler, which is the Join of its creator, only ID,
// Context, Store and Log work, and the other methods fail with ErrNotOpen.
type Room struct {
	id    uint64
	host  host
	store *Store
	ctx   context.Context
	// opening is set until the room's first event after its creation.
	opening atomic.Bool
}

// ErrNotOpen reports a host call made before the server has opened the
// room, such as one made in Game.NewRoom. Nothing was sent; make the call in
// the first Join instead.
var ErrNotOpen = errors.New("sdk: the room is not open before its first Join")

// newRoom returns a room the server has not opened yet.
func newRoom(ctx context.Context, id uint64, h host, store *Store) *Room {
	r := &Room{id: id, host: h, store: store, ctx: ctx}
	r.opening.Store(true)
	return r
}

// call makes a host call about the room and returns the answer.
func (r *Room) call(ctx context.Context, name string, body any) (any, error) {
	if r.opening.Load() {
		return nil, ErrNotOpen
	}
	return r.host.call(ctx, r.id, name, body)
}

// notify makes a host call that has no answer.
func (r *Room) notify(name string, body any) error {
	if r.opening.Load() {
		return ErrNotOpen
	}
	return r.host.notify(r.id, name, body)
}

// ID returns the room's ID.
func (r *Room) ID() uint64 { return r.id }

// Context returns a context that ends when the room closes, or is lost
// with its connection to the server.
func (r *Room) Context() context.Context { return r.ctx }

// Store returns the game's store, whose keys live in the game's own
// namespace.
func (r *Room) Store() *Store { return r.store }

// checkName refuses a message name the server would not pass on.
func checkName(name string) error {
	if err := contract.CheckClientName(name); err != nil {
		return &Error{Code: CodeBadRequest, Message: err.Error()}
	}
	return nil
}

// Send sends a message named name with body to one player of the room.
// The name must be valid UTF-8 of 1 to 255 bytes and must not start with
// "room." or "user.", which the server's own messages use; Send, Broadcast
// and their unreliable forms refuse any other with an *Error of
// CodeBadRequest and send nothing. A body too large or too deeply nested
// to send fails with ErrUnsendable, as with Broadcast, and the game's
// connection stays up.
func (r *Room) Send(player, name string, body any) error {
	if err := checkName(name); err != nil {
		return err
	}
	return r.notify(contract.Send, map[string]any{"player": player, "name": name, "body": body})
}

// Broadcast sends a message to every player of the room except the
// players listed in except.
func (r *Room) Broadcast(name string, body any, except ...string) error {
	if err := checkName(name); err != nil {
		return err
	}
	args := map[string]any{"name": name, "body": body}
	if len(except) > 0 {
		args["except"] = contract.StringsValue(except)
	}
	return r.notify(contract.Broadcast, args)
}

// SendUnreliable sends a message to one player as Send does, in a
// datagram when the player's client has bound one. Such a message may be
// lost or arrive out of order, and the server drops it rather than wait
// for a busy client, so it suits state that the next tick replaces. A
// client without a binding or a confirmed UDP address gets it over its
// connection, and so does any client when the message is too large for a
// datagram.
func (r *Room) SendUnreliable(player, name string, body any) error {
	if err := checkName(name); err != nil {
		return err
	}
	return r.notify(contract.Send,
		map[string]any{"player": player, "name": name, "body": body, "unreliable": true})
}

// BroadcastUnreliable sends a message to every player of the room except
// the players listed in except, unreliably, as SendUnreliable does.
func (r *Room) BroadcastUnreliable(name string, body any, except ...string) error {
	if err := checkName(name); err != nil {
		return err
	}
	args := map[string]any{"name": name, "body": body, "unreliable": true}
	if len(except) > 0 {
		args["except"] = contract.StringsValue(except)
	}
	return r.notify(contract.Broadcast, args)
}

// SetTimer sets a one-shot timer that fires after delay, rounded down to
// milliseconds, and returns its ID. The room's TimerHandler gets it with
// name.
func (r *Room) SetTimer(name string, delay time.Duration) (uint64, error) {
	ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
	defer cancel()
	body, err := r.call(ctx, contract.SetTimer,
		map[string]any{"name": name, "delay_ms": uint64(max(delay, 0) / time.Millisecond)})
	if err != nil {
		return 0, err
	}
	a := contract.ReadArgs(body)
	id := a.Uint("timer")
	return id, a.Err
}

// CancelTimer cancels a timer and reports whether it had not fired yet.
func (r *Room) CancelTimer(id uint64) (bool, error) {
	ctx, cancel := context.WithTimeout(r.ctx, callTimeout)
	defer cancel()
	body, err := r.call(ctx, contract.CancelTimer, map[string]any{"timer": id})
	if err != nil {
		return false, err
	}
	cancelled, _ := contract.ReadArgs(body).Any("cancelled").(bool)
	return cancelled, nil
}

// SetVars changes the room's variables, which clients see in room lists
// and use to find rooms. A nil value deletes a variable. The room's
// players are told what changed. The server refuses a change past its
// limits on variables, 2048 encoded bytes, 8 levels of nesting and 128
// values among them, and changes nothing; it logs the refusal, which
// SetVars does not return.
func (r *Room) SetVars(vars map[string]any) error {
	return r.notify(contract.SetRoomVars, map[string]any{"vars": vars})
}

// Close asks the server to close the room. The handler's Closing runs
// once the server does.
func (r *Room) Close(reason string) error {
	return r.notify(contract.CloseRoom, map[string]any{"reason": reason})
}

// Log writes a line to the server's log, tagged with the game and room.
func (r *Room) Log(level slog.Level, message string) error {
	return r.host.notify(r.id, contract.Log, map[string]any{"level": level.String(), "message": message})
}
