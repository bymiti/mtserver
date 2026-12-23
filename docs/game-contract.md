# Game contract

How a game talks to mtserver, version 1. A game receives events and makes
host calls; the Go SDK in `sdk/go` wraps both, and an SDK for another
language is a thin layer over the messages below.

A game runs as a **game process**: its own OS process, written in any
language, that hosts many rooms; or as a **WASM module**, which the core
runs one instance of per room ([WASM modules](#wasm-modules)). Both carry
the same messages.

## Connection

- The game process listens on a Unix socket, at the path in
  `MTSERVER_GAME_SOCKET`, and the core connects to it. The core either
  starts the process itself (spawn) or connects to one that is already
  running (attach); see [Running games](#running-games).
- The socket carries the protocol's frames and its request, reply, message
  and error messages ([protocol.md](protocol.md)) with the default frame
  limit and no handshake. Each side numbers the messages it sends from 1.
- A message about one room has that room as its target (target type room,
  the room ID). Other messages have no target.
- A request gets exactly one reply or error. A message gets no answer.
- The game reaches the store through the core's store API socket, at the
  path in `MTSERVER_STORE_SOCKET` ([architecture.md](architecture.md#store-api)).
  Its keys live in the namespace of its name.

Players are named by the ID of the client session they play from, which says
nothing about who they are; see [Identifying players](#identifying-players).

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

Sent by the core to the game. All but `game.describe`, `game.detach` and
`game.attach` carry a room target.

| Name | Kind | Body | Answer |
|---|---|---|---|
| `room.created` | request | `options`: the body of the client's `room.create` | null; an error refuses the room |
| `player.joined` | request | `player`, `body`: what the client gave to join with | any value, which the joining client gets; an error keeps the player out |
| `player.left` | message | `player` | |
| `player.message` | request or message | `player`, `name`, `body` | when the client sent a request, the answer goes back to it |
| `tick` | message | `tick` (uint, from 1), `messages`: array of `{player, name, body}` | |
| `timer` | message | `timer` (uint), `name` | |
| `room.closing` | request, or message after a creation that timed out | `reason` | null, once the game has saved what it must |
| `room.sync` | request | null | null, once the game has handled every event about the room sent before |
| `game.detach` | request, no target | null | null |
| `game.attach` | request, no target | `rooms`: array of room IDs | `rooms`: the room IDs the game kept |

- A player is in the room while the game handles its `player.joined`, so
  what the game sends it meanwhile reaches it; a refused player is taken out.
- **Join body.** `body` is always present, and null when the client gave
  nothing. It comes from the request that brought the player in:
  - `room.join`: the request's body. When that is a map, the core takes the
    key `password` out of it, as that key is reserved for the room's password.
  - `room.create`: the same options `room.created` got, without the room's
    settings.
  - `room.quick_join`: the value under the request's key `join`, whether the
    client joined a room that was open or one created for it.
- `player.left` follows a client's `room.leave` and the end of a client
  session. A session that drops but may still resume has not ended.
- **Ticks.** A game with `tick_ms` above 0 gets one `tick` per room per
  interval. The one-way messages its players sent since the previous tick
  arrive in that tick's `messages`, in order, instead of as
  `player.message`; requests still arrive at once as `player.message`. A
  game with no ticks reacts to messages and timers only.
- **Late answers.** The core waits 10 s for the answer to a request. When a
  game process answers later, the core has already told the client that the
  request failed, and it undoes what the game may still do:
  - After `room.created`, it sends `room.closing` with reason `closed` as a
    message, which takes no answer. A game must accept `room.closing` as a
    message as well as a request, and close the room.
  - After `player.joined`, it sends `player.left`. A game must take the
    player out if it let the player in, and ignore a `player.left` for a
    player it does not have.

  Both arrive after the request they undo, so a game that handles a room's
  events in order needs nothing more. A WASM instance that runs out of time is
  stopped instead ([WASM modules](#wasm-modules)).
- **Size.** An event must fit the connection's frame limit once encoded.
  When a client's message would not, as a `player.message`, as the
  `options` of `room.created` or as the `body` of `player.joined`, or nests
  too deeply once wrapped, the client gets `bad_request` and the event does
  not reach the game. When it is the creator's `player.joined`, the room that
  was just created closes. A tick takes a one-way
  message only while the tick still fits the frame limit and the
  encoding's value limit; past either, the sender gets `rate_limited` for
  that message and may send it again after the tick.
- **Backlog.** One-way `player.message` events arrive as fast as clients
  send them, whatever pace the game handles them at, so a game bounds what
  it queues for a room and drops one-way messages past that. The Go SDK
  keeps at most 1024 waiting per room; requests and the core's own events
  are always queued, as the core waits for the answer to each request.
- An error answer reaches the client with its code and message. A code that
  would end a client's connection, such as `bad_frame`, reaches it as
  `internal`.

## Host calls

Sent by the game to the core. All but `log` need a room target, naming a
room of this game that is open. A room opens once the game has answered
`room.created`, so the first event after that, the creator's
`player.joined`, is the first during which these calls work.

| Name | Kind | Body | Reply |
|---|---|---|---|
| `send` | message | `player`, `name`, `body`, optional `unreliable` (bool) | |
| `broadcast` | message | `name`, `body`, optional `except` (array of players), optional `unreliable` | |
| `timer.set` | request | `name`, `delay_ms` (uint, at most one day) | `timer` (uint) |
| `timer.cancel` | request | `timer` | `cancelled` (bool): false when it had fired already |
| `log` | message | `level` (`debug`, `info`, `warn` or `error`), `message`; room target optional | |
| `room.close` | message | optional `reason` | |
| `room.vars.set` | message | `vars`: the change to the room's variables ([lobby.md](lobby.md#variables)) | |

- `send` and `broadcast` reach the players as messages from the room, with
  the given name and body. The name must be valid UTF-8 of 1 to 255 bytes and
  must not start with `room.` or `user.`, which the core's own messages from a
  room use, such as `room.closed`; any other name is a `bad_request`. The Go
  SDK refuses such a name before it sends anything.
- With `unreliable` true, a player whose client has bound UDP and confirmed
  its address gets the message in a datagram when it fits
  ([protocol.md](protocol.md#datagrams)), and any other player gets it on its connection. Such a message may be
  lost or arrive out of order, and a client too busy to take it at once
  drops it, so one slow client cannot hold up the room. It suits state that
  the next tick replaces. A client's one-way messages that come in
  datagrams reach the game as any other, in a tick or as `player.message`.
- `room.vars.set` changes the room's variables and tells its players, as
  [lobby.md](lobby.md#variables) says; a bad change is a `bad_request`.
- A timer fires once, as a `timer` event, unless cancelled first.
- A host call or answer must fit the frame limit too. The Go SDK refuses
  one that does not with `ErrUnsendable` and keeps the connection; an
  answer it cannot send goes out as an `internal` error instead.
- `send`, `broadcast`, `log`, `room.close` and `room.vars.set` may also be
  sent as requests,
  and are then answered with null or an error (`not_found` for a player not
  in the room or a room that is not open, `bad_request` for a bad body).

## Clients and rooms

Clients reach games and rooms through the gateway, with these requests:

| Name | Target | Body | Reply |
|---|---|---|---|
| `room.create` | the game | any value: the room's options | `room` (uint), `joined`: the game's answer to the creator's join |
| `room.join` | the room | any; in a map, the key `password` is the core's | the game's answer to the join |
| `room.leave` | the room | any | null |

A `room.create` map may also carry the room's settings, a `room.join` a
password, and the core answers more requests about rooms itself:
[lobby.md](lobby.md) covers them. The game never sees the settings or the
password.

Every other request or message a member sends to a room reaches the game as
`player.message` (or in a `tick`), except names starting with `room.`,
which are the core's. A client that is not in the room gets `forbidden`; a
room that does not exist gets `not_found`.

A room closes when the game sends `room.close`, when its last player leaves,
when the core stops, or when its game process is lost or its WASM instance
fails. Each player still in it then gets the message `room.closed` from the
room with body `{reason}`: the game's reason, `empty`, `shutdown` or
`game_lost`. The core sends the game `room.closing` first, except when the
game is lost.

## Identifying players

`player` is the ID of an anonymous session. The server has no accounts and no
login, a player who starts a new session gets a new ID, and other clients see
the IDs, so an ID proves nothing about who plays. A game that must know, such
as one that saves progress, checks it when the player joins:

1. The player logs in to the game's own service, which gives the client a
   signed token that names the account and expires soon.
2. The client sends the token in the join body: in the body of `room.join`, in
   the options of `room.create`, or under `join` in `room.quick_join`.
3. The game verifies the signature and the expiry when it handles
   `player.joined`. It refuses a player whose token is missing or wrong with a
   `forbidden` error, and otherwise remembers which account the player ID
   stands for while the player is in the room.
4. The game keys what it saves by the verified account, never by `player`.

A WASM game can do this too, although it has no network: verifying a signature
needs only the token, a clock, which the instance has, and the public key,
which has to be built into the module, as an instance's environment holds only
the game's name.

## WASM modules

A WASM game is a WASI preview 1 reactor module. The core compiles it once,
asks a first instance to describe the game, and then starts one instance
per room, from `room.created` until the room closes. The Go SDK builds one
with `GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared`.

The module exports `_initialize()`, which the core calls once when an
instance starts, and `mtserver_event(size i32)`, which handles one event, or
the describe request, of `size` bytes. It imports from module `mtserver`:

| Import | Signature | |
|---|---|---|
| `recv` | `(ptr i32)` | Copies the message waiting for the module to `ptr`: the event being handled, or the answer to the module's last request |
| `send` | `(ptr i32, size i32) → i32` | Takes one message of `size` bytes at `ptr`: the answer to the event, or a host call. Returns the size of the host call's answer, waiting for `recv`, or 0 when there is none |
| `store` | `(ptr i32, size i32) → i32` | Takes one store API request ([architecture.md](architecture.md#store-api)) and returns the size of its answer, waiting for `recv` |

- The messages are those of a game connection, in the same encoding, with
  the same frame limit, each side numbering what it sends from 1.
- During an event the module reads it with `recv`, makes host and store
  calls, which are answered at once, and answers a request by sending its
  reply or error before `mtserver_event` returns. Host and store calls work
  only during an event.
- A store request that names a game must name this one: a WASM game reaches
  only its own namespace. Player records, shared by every game, and match
  records read by ID name no game.
- An instance has WASI's clocks and random source, writes to the core's
  standard output and error, and has no files or network.
- **Memory.** One instance gets at most `MTSERVER_WASM_MEMORY_MB` MiB, 64 by
  default. A module that needs more to start does not load, and the error in
  the core's log names the variable. For an instance that asks for more
  later, `memory.grow` fails, which ends a Go game's room as a failure.
- **Failure.** An instance that traps, exits, breaks these rules, or is
  still handling an event when the core's call timeout (10 s) passes is
  stopped, whether it is running, sleeping or waiting on a store call. Its
  room closes with `game_lost`, without `room.closing`, and a client
  waiting on the event gets `internal`. The game's other rooms run
  on, and new rooms start new instances.

## Running games

`MTSERVER_GAMES` lists the games, comma-separated, each as
`id:name:spawn:command`, `id:name:attach:socket` or `id:name:wasm:path`.
Game processes need `MTSERVER_STORE_SOCKET`.

A game process is trusted code. It runs as the same user as the core, so it
can reach whatever that user can, the core's files and memory included. Run a
game you do not trust as a WASM module, which reaches only what the core gives
it.

- **spawn** starts `command`, the path of a program. It takes no arguments and
  cannot contain a comma, so settings go through the environment. The process
  runs with `MTSERVER_GAME_SOCKET` set to
  `game-<id>.sock` beside the store socket, `MTSERVER_STORE_SOCKET`,
  and `MTSERVER_GAME_NAME` set to `name`. The process also inherits the
  core's environment, which is how an operator configures a game, except for
  these variables: `MTSERVER_POSTGRES_URL`, `MTSERVER_REDIS_URL`,
  `MTSERVER_ADMIN_TOKEN`, `MTSERVER_ADMIN_ADDR`, `MTSERVER_HANDOVER_SOCKET`,
  `MTSERVER_TAKE_OVER` and `MTSERVER_CORE_COMMAND`. Leaving them out keeps
  a game that prints or reports its environment from leaking the core's
  credentials; it is no barrier against a hostile game. The core stops the process
  with SIGTERM when it stops. A process an earlier core started and left
  running when it crashed is stopped the same way, once the core finds it
  still listening on the socket, before the core starts the game again.
- **attach** connects to a game process already listening at `socket`.
  The core leaves it running when it stops.
- **wasm** runs the WASM module at `path`, with `MTSERVER_GAME_NAME`
  set to `name` in each instance's environment, and nothing of the core's
  environment. A module that does not
  load is tried again with the waits below; until it loads, `room.create`
  gets `internal`. When the core stops, it closes the module's rooms,
  telling the game.

The core keeps each game reachable. When a game's process exits or its
connection drops, only that game's rooms close, with `game_lost`; the core
then starts the process again (spawn) or reconnects (attach), waiting
200 ms after the first failure and twice as long after each quick one, up to
30 s. Until the game is back, `room.create` gets `internal`.

A game can also give up one room and keep the rest: it sends `room.close` with
reason `game_lost`. The Go SDK does this when a room handler panics, so only
that room ends.

A game can run several versions at once, each a process or module of its
own, while a new version replaces an old one; [updates.md](updates.md)
covers loading them.

## Core updates

When a new core takes over from a running one ([updates.md](updates.md)),
game processes keep running and keep their rooms:

1. For each room, the old core sends `room.sync` and waits for its answer.
   The game answers once it has handled every event about the room sent
   before, so what those events made it send reaches the core first.
2. The old core sends `game.detach` and closes the connection. The game
   keeps its rooms, their state and their pending work, and waits for a
   core to connect, for up to 60 s.
3. The new core connects, sends `game.describe`, and then `game.attach`
   with the IDs of the rooms it takes over. The game keeps those rooms,
   closes the others as lost, without `room.closing`, and answers with the
   rooms it kept. The core closes any room missing from the answer with
   `game_lost`.

Timers, ticks, room settings and variables live in the core and carry
over with it. When no core attaches within 60 s, or the next connection
sends anything but `game.attach` after `game.describe`, the game drops
the rooms it kept. A connection that closes without `game.detach` ends the
game's rooms as before.

A host call about a room is lost when the game sends it after its last answer
to `room.sync` and before the new core has the answer to `game.attach`: a
message without a trace but a line in the core's log, a request with
`not_found`. That happens to what the game sends on its own, such as from a
background task, not to what it sends while it handles an event. While another
room of the game hangs, this lasts up to 15 s.
A game that sends on its own holds such calls back from its answer to
`room.sync` until the next event about the room, or repeats what matters.

The old core gives all games together 15 s for the first two steps. A room
whose game does not answer `room.sync`, or another request about the room,
within 10 s or before that time is up closes with `game_lost`. The old core
stops a process it started that does not answer `game.detach`, and the new
core starts it afresh ([updates.md](updates.md#games-that-hang)).

WASM rooms live inside the core: a core update closes them, telling the
game, with reason `shutdown`.
