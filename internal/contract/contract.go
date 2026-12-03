// Package contract names the events, host calls and client requests of the
// game contract, which the core and every game SDK share.
// docs/game-contract.md is the specification.
//
// On a game socket both sides send the protocol's request, reply, message
// and error messages (docs/protocol.md), with no handshake. Messages about
// one room carry that room as their target; the others have no target.
package contract

// Version is the game contract version this build speaks.
const Version uint64 = 1

// Environment variables the core sets for a game.
const (
	// EnvGameSocket is the path of the Unix socket the game process
	// listens on; the core connects to it.
	EnvGameSocket = "GOPHERSERVER_GAME_SOCKET"
	// EnvStoreSocket is the path of the core's store API socket.
	EnvStoreSocket = "GOPHERSERVER_STORE_SOCKET"
	// EnvGameName is the name the core is configured with for the game,
	// set for a game process the core starts and for a WASM instance.
	EnvGameName = "GOPHERSERVER_GAME_NAME"
)

// Events, sent by the core to a game.
const (
	// Describe asks the game who it is: request {versions} → {version,
	// name, game_version, state_version, tick_ms}. It is the first message
	// on every connection.
	Describe = "game.describe"
	// RoomCreated tells the game about a new room: request, room target,
	// {options} → null, where options is the body of the client's create
	// request. An error refuses the room.
	RoomCreated = "room.created"
	// RoomClosing tells the game a room is closing: request, room target,
	// {reason} → null. The core waits for the answer, so the game can save
	// what it must first.
	RoomClosing = "room.closing"
	// PlayerJoined asks the game to let a player in: request, room target,
	// {player} → any body, which the joining client gets. An error keeps
	// the player out.
	PlayerJoined = "player.joined"
	// PlayerLeft tells the game a player left: message, room target,
	// {player}.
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
)

// Host calls, sent by a game to the core.
const (
	// Send sends a message to one player of a room: message, room target,
	// {player, name, body}.
	Send = "send"
	// Broadcast sends a message to every player of a room: message, room
	// target, {name, body} and optionally {except: [players]}.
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
)

// Client requests the core answers, and the message it sends clients.
const (
	// ClientCreateRoom creates a room and joins the client to it: request
	// to a game target, any body (the room's options) → {room, joined},
	// where joined is the game's answer to the join.
	ClientCreateRoom = "room.create"
	// ClientJoinRoom joins the client to a room: request to a room target
	// → the game's answer to the join.
	ClientJoinRoom = "room.join"
	// ClientLeaveRoom takes the client out of a room: request to a room
	// target → null.
	ClientLeaveRoom = "room.leave"
	// ClientRoomClosed tells each player still in a room that it closed:
	// message from the room, {reason}.
	ClientRoomClosed = "room.closed"
)

// Reasons a room closes, besides the one a game gives in CloseRoom.
const (
	ReasonEmpty    = "empty"     // its last player left
	ReasonShutdown = "shutdown"  // the core is stopping
	ReasonGameLost = "game_lost" // its game process stopped or dropped the connection
	ReasonClosed   = "closed"    // the game closed it without a reason
)
