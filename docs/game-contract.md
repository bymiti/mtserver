# Game contract

How a game talks to gopherserver, version 1. A game receives events and makes
host calls; the Go SDK in `sdk/go` wraps both, and an SDK for another
language is a thin layer over the messages below.

A game runs as a **game process**: its own OS process, written in any
language, that hosts many rooms.

## Connection

- The game process listens on a Unix socket, at the path in
  `GOPHERSERVER_GAME_SOCKET`, and the core connects to it. The core either
  starts the process itself (spawn) or connects to one that is already
  running (attach); see [Running games](#running-games).
- The socket carries the protocol's frames and its request, reply, message
  and error messages ([protocol.md](protocol.md)) with the default frame
  limit and no handshake. Each side numbers the messages it sends from 1.
- A message about one room has that room as its target (target type room,
  the room ID). Other messages have no target.
- A request gets exactly one reply or error. A message gets no answer.
- The game reaches the store through the core's store API socket, at the
  path in `GOPHERSERVER_STORE_SOCKET` ([architecture.md](architecture.md#store-api)).
  Its keys live in the namespace of its name.

Players are named by the ID of the client session they play from.

## Describe

The first message on every connection is the core's request
`game.describe`:

| | Body |
|---|---|
| Request | `versions`: array of uint, the contract versions the core speaks |
| Reply | `version` (uint), `name` (string), `game_version` (string), `state_version` (uint), `tick_ms` (uint) |

- `version` is the contract version the game picked from `versions`.
- `name` must be the name the core is configured with for the game; the
  core drops a connection that declares another name.
- `state_version` is the version of the game's room state, bumped whenever
  its shape changes.
- `tick_ms` is the time between ticks of each room, at most one hour; 0
  means no ticks.

## Events

Sent by the core to the game. All carry a room target.

| Name | Kind | Body | Answer |
|---|---|---|---|
| `room.created` | request | `options`: the body of the client's `room.create` | null; an error refuses the room |
| `player.joined` | request | `player` | any value, which the joining client gets; an error keeps the player out |
| `player.left` | message | `player` | |
| `player.message` | request or message | `player`, `name`, `body` | when the client sent a request, the answer goes back to it |
| `tick` | message | `tick` (uint, from 1), `messages`: array of `{player, name, body}` | |
| `timer` | message | `timer` (uint), `name` | |
| `room.closing` | request | `reason` | null, once the game has saved what it must |

- A player is in the room while the game handles its `player.joined`, so
  what the game sends it meanwhile reaches it; a refused player is taken out.
- `player.left` follows a client's `room.leave` and the end of a client
  session. A session that drops but may still resume has not ended.
- **Ticks.** A game with `tick_ms` above 0 gets one `tick` per room per
  interval. The one-way messages its players sent since the previous tick
  arrive in that tick's `messages`, in order, instead of as
  `player.message`; requests still arrive at once as `player.message`. A
  game with no ticks reacts to messages and timers only.
- **Size.** An event must fit the connection's frame limit once encoded.
  When a client's message would not, as a `player.message` or as the
  `options` of `room.created`, or nests too deeply once wrapped, the client
  gets `bad_request` and nothing reaches the game. A tick takes a one-way
  message only while the tick still fits the frame limit and the
  encoding's value limit; past either, the sender gets `rate_limited` for
  that message and may send it again after the tick.
- An error answer reaches the client with its code and message. A code that
  would end a client's connection, such as `bad_frame`, reaches it as
  `internal`.

## Host calls

Sent by the game to the core. All but `log` need a room target, naming a
room of this game that is open.

| Name | Kind | Body | Reply |
|---|---|---|---|
| `send` | message | `player`, `name`, `body` | |
| `broadcast` | message | `name`, `body`, optional `except` (array of players) | |
| `timer.set` | request | `name`, `delay_ms` (uint, at most one day) | `timer` (uint) |
| `timer.cancel` | request | `timer` | `cancelled` (bool): false when it had fired already |
| `log` | message | `level` (`debug`, `info`, `warn` or `error`), `message`; room target optional | |
| `room.close` | message | optional `reason` | |

- `send` and `broadcast` reach the players as messages from the room, with
  the given name and body.
- A timer fires once, as a `timer` event, unless cancelled first.
- A host call or answer must fit the frame limit too. The Go SDK refuses
  one that does not with `ErrUnsendable` and keeps the connection; an
  answer it cannot send goes out as an `internal` error instead.
- `send`, `broadcast`, `log` and `room.close` may also be sent as requests,
  and are then answered with null or an error (`not_found` for a player not
  in the room or a room that is not open, `bad_request` for a bad body).

## Clients and rooms

Clients reach games and rooms through the gateway, with these requests:

| Name | Target | Body | Reply |
|---|---|---|---|
| `room.create` | the game | any value: the room's options | `room` (uint), `joined`: the game's answer to the creator's join |
| `room.join` | the room | any | the game's answer to the join |
| `room.leave` | the room | any | null |

Every other request or message a member sends to a room reaches the game as
`player.message` (or in a `tick`). A client that is not in the room gets
`forbidden`; a room that does not exist gets `not_found`.

A room closes when the game sends `room.close`, when its last player leaves,
when the core stops, or when its game process is lost. Each player still in
it then gets the message `room.closed` from the room with body `{reason}`:
the game's reason, `empty`, `shutdown` or `game_lost`. The core sends the
game `room.closing` first, except when the game is lost.

## Running games

`GOPHERSERVER_GAMES` lists the games, comma-separated, each as
`id:name:spawn:command` or `id:name:attach:socket`. Games need
`GOPHERSERVER_STORE_SOCKET`.

- **spawn** starts `command` with `GOPHERSERVER_GAME_SOCKET` set to
  `game-<id>.sock` beside the store socket, and `GOPHERSERVER_STORE_SOCKET`.
  The core stops the process with SIGTERM when it stops.
- **attach** connects to a game process already listening at `socket`.
  The core leaves it running when it stops.

The core keeps each game reachable. When a game's process exits or its
connection drops, only that game's rooms close, with `game_lost`; the core
then starts the process again (spawn) or reconnects (attach), waiting
200 ms after the first failure and twice as long after each quick one, up to
30 s. Until the game is back, `room.create` gets `internal`.
