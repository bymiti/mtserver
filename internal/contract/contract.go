// Package contract names the events, host calls and client requests of the
// game contract, which the core and every game SDK share.
// docs/game-contract.md is the specification.
//
// On a game socket both sides send the protocol's request, reply, message
// and error messages (docs/protocol.md), with no handshake. Messages about
// one room carry that room as their target; the others have no target.
package contract

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/bymiti/mtserver/internal/protocol"
)

// Version is the game contract version this build speaks.
const Version uint64 = 1

// Environment variables the core sets for a game.
const (
	// EnvGameSocket is the path of the Unix socket the game process
	// listens on; the core connects to it.
	EnvGameSocket = "MTSERVER_GAME_SOCKET"
	// EnvStoreSocket is the path of the core's store API socket.
	EnvStoreSocket = "MTSERVER_STORE_SOCKET"
	// EnvGameName is the name the core is configured with for the game,
	// set for a game process the core starts and for a WASM instance.
	EnvGameName = "MTSERVER_GAME_NAME"
)

// Events, sent by the core to a game.
const (
	// Describe asks the game who it is: request {versions} → {version,
	// name, game_version, state_version, tick_ms}. It is the first message
	// on every connection.
	Describe = "game.describe"
	// Detach tells a game process that the core is handing its rooms to
	// a core that takes over: request, no target, null → null. The game
	// keeps its rooms when the connection then closes, for the next
	// connection to attach, until DetachTimeout passes.
	Detach = "game.detach"
	// Attach takes over a game process's rooms after a detach: request,
	// no target, {rooms: [room IDs]} → {rooms: [room IDs]}. It follows
	// describe on the next connection. The game keeps the rooms both
	// lists name and closes its other rooms as lost; the reply lists the
	// rooms it kept.
	Attach = "game.attach"
	// RoomCreated tells the game about a new room: request, room target,
	// {options} → null, where options is the body of the client's create
	// request. An error refuses the room.
	RoomCreated = "room.created"
	// RoomClosing tells the game a room is closing: request, room target,
	// {reason} → null. The core waits for the answer, so the game can save
	// what it must first. After a RoomCreated the game did not answer in
	// time it comes as a message instead, as the core has given up on that
	// room.
	RoomClosing = "room.closing"
	// PlayerJoined asks the game to let a player in: request, room target,
	// {player, body} → any body, which the joining client gets. An error
	// keeps the player out. body is what the client gave to join with, null
	// when it gave nothing: the body of its room.join without the key
	// JoinPassword, the options of its room.create, or the value under
	// QuickJoinBody of its room.quick_join.
	PlayerJoined = "player.joined"
	// PlayerLeft tells the game a player left: message, room target,
	// {player}. It also follows a PlayerJoined the game did not answer in
	// time, as the core has given up on that join.
	PlayerLeft = "player.left"
	// PlayerMessage carries a client's message to the room: room target,
	// {player, name, body}. It is a request, whose answer goes back to the
	// client, when the client sent a request, and a message otherwise.
	PlayerMessage = "player.message"
	// Tick is one tick of a room whose game asked for ticks: message, room
	// target, {tick, messages}. messages holds the player messages that
	// arrived since the previous tick, each {player, name, body}.
	Tick = "tick"
	// Timer tells the game a timer it set has fired: message, room target,
	// {timer, name}.
	Timer = "timer"
	// RoomSync asks the game to answer once it has handled every event
	// about the room sent before: request, room target, null → null. What
	// those events made the game send reaches the core before the answer.
	// The core sends it before handing a room over to another core.
	RoomSync = "room.sync"
)

// Host calls, sent by a game to the core.
const (
	// Send sends a message to one player of a room: message, room target,
	// {player, name, body} and optionally {unreliable: true}, which sends
	// it in a datagram when the player's client has bound one.
	Send = "send"
	// Broadcast sends a message to every player of a room: message, room
	// target, {name, body} and optionally {except: [players]} and
	// {unreliable: true}, as for Send.
	Broadcast = "broadcast"
	// SetTimer sets a one-shot timer: request, room target, {name,
	// delay_ms} → {timer}.
	SetTimer = "timer.set"
	// CancelTimer cancels a timer: request, room target, {timer} →
	// {cancelled}.
	CancelTimer = "timer.cancel"
	// Log writes to the core's log: message, room target or none, {level,
	// message}. level is debug, info, warn or error.
	Log = "log"
	// CloseRoom closes a room: message, room target, {reason}.
	CloseRoom = "room.close"
	// SetRoomVars changes room variables: message, room target, {vars},
	// where a null value deletes a variable. The room's players get
	// ClientRoomVarsChanged.
	SetRoomVars = "room.vars.set"
)

// Client requests the core answers, and the message it sends clients.
const (
	// ClientCreateRoom creates a room and joins the client to it: request
	// to a game target, any body (the room's options) → {room, joined},
	// where joined is the game's answer to the join.
	ClientCreateRoom = "room.create"
	// ClientJoinRoom joins the client to a room: request to a room target
	// → the game's answer to the join. The game gets the body, without the
	// key JoinPassword when it is a map.
	ClientJoinRoom = "room.join"
	// JoinPassword is the key of a ClientJoinRoom body that holds the
	// room's password. It is the core's, so the game never sees it.
	JoinPassword = "password"
	// ClientLeaveRoom takes the client out of a room: request to a room
	// target → null.
	ClientLeaveRoom = "room.leave"
	// ClientRoomClosed tells each player still in a room that it closed:
	// message from the room, {reason}.
	ClientRoomClosed = "room.closed"
)

// Lobby requests, which the core answers itself; docs/lobby.md specifies
// them. Every client request or message to a room whose name starts with
// RoomPrefix is the core's and never reaches the game.
const (
	RoomPrefix = "room."
	// UserPrefix starts the names of messages about user variables and
	// private messages. Like RoomPrefix, it is reserved for the core in
	// messages from a room to its players.
	UserPrefix = "user."

	// ClientListRooms lists a game's rooms: request to a game target.
	ClientListRooms = "room.list"
	// ClientQuickJoin joins the client to an open room of a game that
	// matches its filters, or creates one: request to a game target →
	// {room, joined}.
	ClientQuickJoin = "room.quick_join"
	// QuickJoinBody is the key of a ClientQuickJoin body that holds what
	// the game gets as the body of PlayerJoined.
	QuickJoinBody = "join"
	// ClientRoomInfo describes a room to one of its players: request to a
	// room target.
	ClientRoomInfo = "room.info"
	// ClientSetRoomVars changes room variables; only the room's owner
	// may. Request or message to a room target, {vars}.
	ClientSetRoomVars = SetRoomVars
	// ClientRoomSettings changes a room's capacity or password; only the
	// room's owner may. Request or message to a room target.
	ClientRoomSettings = "room.settings"
	// ClientRoomMessage sends a message to every player of a room, the
	// sender included: request or message to a room target, any body.
	ClientRoomMessage = "room.message"
	// ClientRoomVarsChanged tells a room's players its variables changed:
	// message from the room, {vars} and the player who changed them.
	ClientRoomVarsChanged = "room.vars.changed"
	// ClientUserVarsChanged tells the other players of each room a player
	// is in that its user variables changed: message from the room,
	// {player, vars}.
	ClientUserVarsChanged = "user.vars.changed"

	// ClientSetUserVars changes the client's user variables: request or
	// message to the server, {vars}.
	ClientSetUserVars = "user.vars.set"
	// ClientUserMessage sends a private message to another client: request
	// or message to the server, {to, body}. The other client gets it from
	// the server as {player, body}.
	ClientUserMessage = "user.message"
	// ClientAdminLogin makes the session an admin: request to the server,
	// {token}.
	ClientAdminLogin = "admin.login"
	// ClientAdminBroadcast sends a message to every client session: request
	// to the server from an admin, {body} → {sent}. Each client gets
	// ClientAdminMessage from the server with body as its body.
	ClientAdminBroadcast = "admin.broadcast"
	ClientAdminMessage   = "admin.message"
)

// Reasons a room closes, besides the one a game gives in CloseRoom.
const (
	ReasonEmpty    = "empty"     // its last player left
	ReasonShutdown = "shutdown"  // the core is stopping
	ReasonGameLost = "game_lost" // its game process stopped or dropped the connection
	ReasonClosed   = "closed"    // the game closed it without a reason
)

// DetachTimeout is how long a game process keeps its rooms after a
// detach while no core attaches to them.
const DetachTimeout = 60 * time.Second

// CheckClientName checks the name of a message a game sends to its
// players. A name must not be empty, longer than protocol.MaxNameLen bytes
// or invalid UTF-8, and must not start with RoomPrefix or UserPrefix, which
// mark the core's own messages from a room.
func CheckClientName(name string) error {
	switch {
	case name == "":
		return errors.New("the message name is empty")
	case len(name) > protocol.MaxNameLen:
		return fmt.Errorf("the message name is %d bytes, over %d", len(name), protocol.MaxNameLen)
	case !utf8.ValidString(name):
		return errors.New("the message name is not valid UTF-8")
	}
	for _, prefix := range []string{RoomPrefix, UserPrefix} {
		if strings.HasPrefix(name, prefix) {
			return fmt.Errorf("the message name %q starts with %q, which is reserved for the server", name, prefix)
		}
	}
	return nil
}
