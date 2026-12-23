package sdk

import (
	"fmt"
	"time"
)

// Info describes a game to the server.
type Info struct {
	// Name is the game's name. It must match the name the server is
	// configured with, and it names the game's store namespace.
	Name string
	// Version is the game's version, such as "1.4.0".
	Version string
	// StateVersion is the version of the game's room state. A game bumps it
	// whenever the shape of its room state changes.
	StateVersion uint64
	// Tick is the time between ticks of each room. Zero means the game is
	// turn-based and gets no ticks: it reacts to messages and timers only.
	// With ticks, one-way player messages arrive batched in each tick.
	Tick time.Duration
}

// Game is a game: it describes itself and starts a handler for each room
// the server creates.
//
// A value from the server or a client, such as options or a message body,
// is nil, a bool, int64, uint64, float32, float64, string, []byte, []any or
// map[string]any, and the last two hold values of the same types. A client
// picks the type, and may send one number as an int64, a uint64 or a float,
// so read numbers with Int, Uint and Float and check every type assertion.
//
// A value a game sends, whether an answer, a message body, a variable or a
// value to store, may be of any of those types and of the other built-in
// integer types. Nothing else can be sent: a struct, a []string or a
// map[string]int fails with ErrUnsendable, and as an answer it reaches the
// client as an internal error.
type Game interface {
	Info() Info
	// NewRoom returns the handler for a new room. options is the body of
	// the client's create request. An error refuses the room, and its
	// creator gets it. The room is not open yet: r's host calls, such as
	// SetVars, SetTimer and Broadcast, fail with ErrNotOpen until the
	// creator's Join, which comes next.
	NewRoom(r *Room, options any) (RoomHandler, error)
}

// RoomHandler handles the events of one room. The SDK calls its methods
// one at a time, in the order the events arrive; different rooms run
// concurrently. A player is named by the ID of the client session it plays
// from. Game lists the Go types that bodies arrive in and that results may
// have.
//
// When a method panics, only its room ends: the players get "game_lost", no
// method is called again, Closing included, and a request being handled is
// answered with an internal error. A panic in a goroutine the game started
// itself ends the whole process, and one while a lock shared between rooms
// is held leaves it locked for the others unless a defer unlocks it. Go's
// fatal errors, such as two rooms writing one map at the same time, are not
// panics and end the process too.
type RoomHandler interface {
	// Join lets a player in. body is what the client gave to join with,
	// nil when it gave nothing: the body of its join request without the
	// room's password, the options it created the room with, or the join
	// value of its quick join. The player ID is anonymous, so a game that
	// must know who plays has clients put a signed token in body and
	// checks it here. The result goes to the joining client; an error keeps
	// the player out.
	Join(player string, body any) (any, error)
	// Leave tells the room a player left or disconnected for good. It is
	// also called for a player whose Join took longer than the server
	// waits, even when Join refused the player, so it must ignore a player
	// that is not in the room.
	Leave(player string)
	// Message handles a player's message. When the client sent a request,
	// the result or error answers it; otherwise both are dropped.
	Message(player, name string, body any) (any, error)
	// Closing tells the room it is closing, with the reason. The room
	// saves what it must before returning.
	Closing(reason string)
}

// TickHandler is implemented by a RoomHandler of a game with ticks.
type TickHandler interface {
	// Tick runs one tick, numbered from 1, with the one-way player
	// messages that arrived since the previous tick.
	Tick(n uint64, messages []PlayerMessage)
}

// TimerHandler is implemented by a RoomHandler that sets timers.
type TimerHandler interface {
	// Timer tells the room the timer it set as id, under name, has fired.
	Timer(id uint64, name string)
}

// PlayerMessage is one message from a player.
type PlayerMessage struct {
	Player string // the ID of the player's session
	Name   string
	// Body is what the client sent, in one of the Go types that Game lists.
	Body any
}

// Error codes a game can answer a client with.
const (
	CodeBadRequest = "bad_request" // the request body is wrong
	CodeForbidden  = "forbidden"   // not allowed for this player now
	CodeNotFound   = "not_found"   // unknown name or thing
	CodeInternal   = "internal"    // the game failed
)

// Error is an error with a code the client sees. A handler error of
// another type reaches the client as an internal error.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string {
	if e.Message == "" {
		return e.Code
	}
	return e.Code + ": " + e.Message
}

// Errorf returns an *Error with code and a formatted message.
func Errorf(code, format string, args ...any) error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}
