# Changelog

What changed in each version, breaking changes first.
[docs/compatibility.md](docs/compatibility.md) says what may change.

## 0.2.0-alpha.1

The first alpha. It takes away the known ways in which one client could stop the server or end another player's session, and adds a JavaScript client, limits, and guides for game authors and hosts.

### Breaking

Updating:

- **Going from 0.1.0 needs a full restart**, which ends the rooms. The format in which one core hands over to the next has changed, and a live update works only between builds with the same format.

Games:

- **WASM modules** import from the module `mtserver` and export `mtserver_event`. Build them again with this version's SDK.
- **Join bodies.** `player.joined` carries `body`, what the client gave to join with. In the Go SDK, `RoomHandler.Join(player)` is now `Join(player string, body any)`.
- **Message names** that start with `room.` or `user.` are reserved for the server. A game that sends one gets `bad_request`.
- **`room.closing` may come as a one-way message**, and `player.left` for a player that is not in the room. They undo a creation or a join that the game answered too late.
- **Environment.** Game processes no longer inherit `MTSERVER_POSTGRES_URL`, `MTSERVER_REDIS_URL`, `MTSERVER_ADMIN_TOKEN`, `MTSERVER_ADMIN_ADDR`, `MTSERVER_HANDOVER_SOCKET`, `MTSERVER_TAKE_OVER` and `MTSERVER_CORE_COMMAND`.
- **WASM memory.** One instance gets at most 64 MiB instead of 256 MiB (`MTSERVER_WASM_MEMORY_MB`).
- **Calls in `NewRoom`.** In the Go SDK, host calls other than `Log` and `Store` fail with `sdk.ErrNotOpen` until the room's first `Join`, because the server has not opened the room yet. Set the first variables and timers there.
- **Hung games.** In a core update, a room whose game does not answer closes with `game_lost`, after at most 15 seconds for all games together.

Clients:

- **Message size.** The server accepts messages of up to 64 KiB instead of 1 MiB (`MTSERVER_MAX_FRAME`), and 8 KiB for the first one. The welcome says the limit.
- **Full servers.** The server takes at most 10,000 connections and 20,000 sessions (`MTSERVER_MAX_CONNS`, `MTSERVER_MAX_SESSIONS`). Past that it closes a new TCP connection, answers a WebSocket upgrade with 503, or a hello with `rate_limited`.
- **UDP.** A client has to answer `udp.challenge` with `udp.confirm` before it gets `udp.pong`, or state in datagrams. One that does not gets everything over its connection.
- **Pace.** The server reads at most 100 messages and 256 KiB a second from one connection, with bursts above that. WebSocket's own pings and pongs count as messages, and a compressed message counts with the larger of its two sizes. A client that stays over the pace for more than a second, and falls behind with its acknowledgements, has messages refused with `rate_limited`.
- **Unacknowledged messages.** The server sends pings, which a client must answer. One that falls behind misses messages that other clients caused. A session ends when it has more than 4 MiB unacknowledged, instead of 16 MiB. When all sessions together hold more than 512 MiB (`MTSERVER_REPLAY_MEMORY_MB`), those that hold the most end first, whether or not their client is connected.
- **Busy rooms.** A message to a room that stays busy fails with `rate_limited` after 1 second, instead of `internal` after 10.
- **Variables.** A set of room or user variables, and a change to one, nests at most 8 levels and holds at most 128 values. The filters of `room.list` and `room.quick_join` have the same limits as a set of variables, 32 names and 2048 bytes among them.
- **Relayed messages.** The body of `room.message` and `user.message` is at most 8192 bytes.
- **Rooms.** A client that is in 8 rooms cannot create another, and the server opens at most 10,000 rooms, 256 of them WASM rooms. Past that, creating one gets `rate_limited`.
- **Large rooms.** `room.info` leaves out the variables of some players when there are too many, and then has `vars_omitted`.

Command line:

- `mtserver` with an argument it does not know prints its usage and exits with 2, instead of starting the server.

### Added

- A [JavaScript client](https://github.com/bymiti/mtserver/blob/v0.2.0-alpha.1/sdk/js/README.md) for browsers and Node, which resumes its session by itself, and a [page to play tic-tac-toe](https://github.com/bymiti/mtserver/blob/v0.2.0-alpha.1/examples/README.md#tic-tac-toe-in-a-browser).
- [Settings for every limit](https://github.com/bymiti/mtserver/blob/v0.2.0-alpha.1/docs/getting-started.md#limits) on clients, rooms and memory: `MTSERVER_MAX_FRAME`, `MTSERVER_MAX_CONNS`, `MTSERVER_MAX_SESSIONS`, `MTSERVER_MESSAGE_RATE`, `MTSERVER_BYTE_RATE`, `MTSERVER_REPLAY_MEMORY_MB`, `MTSERVER_MAX_ROOMS`, `MTSERVER_MAX_WASM_ROOMS`, `MTSERVER_MAX_ROOMS_PER_SESSION` and `MTSERVER_WASM_MEMORY_MB`.
- Join bodies let a game check who plays with a signed token ([game-contract.md](https://github.com/bymiti/mtserver/blob/v0.2.0-alpha.1/docs/game-contract.md#identifying-players)). A quick join passes one under `join`.
- `mtserver version`, `mtserver health` and `mtserver help`, `GET /healthz` on the WebSocket port, and `MTSERVER_LOG_LEVEL`.
- The container image has a health check, reports its version, and has the directory `/run/mtserver` for sockets.
- `sdk.Int`, `sdk.Uint` and `sdk.Float` read a number of any type.
- Guides for [game authors](https://github.com/bymiti/mtserver/blob/v0.2.0-alpha.1/docs/writing-a-game.md) and [self-hosting](https://github.com/bymiti/mtserver/blob/v0.2.0-alpha.1/docs/self-hosting.md), and encoding [test vectors](https://github.com/bymiti/mtserver/blob/v0.2.0-alpha.1/testdata/vectors/README.md) for other implementations.

### Changed

- A panic in a Go room handler ends only its room, not the whole game process.
- An answer that a game cannot send reaches the client as "the game's answer could not be sent; see the game's log".
- An int and a uint of the same value match in room filters.
- The server logs a warning when it refuses a browser page's origin.
- The admin API answers 409 to unloading a version that is still loading.

### Fixed

- Running out of file descriptors no longer stops the server.
- A client that floods others with messages no longer ends their sessions.
- Variables of clients, many rooms or one hung game no longer make a core update fail.
- Players get `room.closed` with reason `shutdown` when the server stops for a full restart, at once or when they resume.
- A hung game no longer holds up a stop of the server for longer than about 15 seconds.
- A game that connects to the store socket during a core update reaches the new core.
- Plain HTTP connections to the WebSocket port no longer stay open for good.
- The server no longer sends a room's state to a UDP address that the client has not confirmed.

## 0.1.0

The first version: a single-node server with sessions that resume, games as processes or WASM modules, a lobby, UDP, the Go SDK and live updates.
