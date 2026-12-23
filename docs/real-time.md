# Real-time play

How mtserver runs real-time games, and how fast it does so.

## Ticks

A game asks for a tick interval when it describes itself
([game-contract.md](game-contract.md#describe)). The core then sends each of
the game's rooms one `tick` event per interval, carrying the one-way
messages the room's players sent since the previous tick, in order. A game
process gets one call per room per tick however many players send, and a
WASM instance one event. Requests skip the batch and reach the game at
once. A tick that would grow past the frame limit refuses further messages
with `rate_limited` until it has gone out.

## UDP

A client that has a session over TCP or WebSocket can bind UDP beside it
([protocol.md](protocol.md#datagrams)). It then sends one-way messages, such
as its inputs, in datagrams, and gets the messages a game sends unreliably,
such as each tick's state, in datagrams too. Every datagram carries the
binding's ID and a tag made with the binding's key, which the client got
over its connection, and a sequence number the receiver takes only once.
Datagrams are authenticated, but not encrypted.

The core sends datagrams only to an address that the client has confirmed by
answering a small challenge sent there
([protocol.md](protocol.md#address)). So nobody can aim a room's state at
someone else, and a client that datagrams cannot reach keeps getting its
state over the connection. When a client's address changes, its state goes
to the old address until it confirms the new one. A message too large for a
datagram, or for a client without a binding or a confirmed address, such as
any browser, goes over the connection instead.

Unreliable messages never wait: a room or a client that is too busy drops
them, so one slow client cannot hold up a room's ticks. The core drops a
message a game sent unreliably when:

- the core already has 256 messages waiting to be taken in for that client;
- it cannot go in a datagram and the client is disconnected, so a client that
  resumes gets no state from while it was away;
- it cannot go in a datagram and the client has left 512 messages or 128 KiB
  unacknowledged. The core asks for an acknowledgement at a quarter of that
  ([protocol.md](protocol.md#limits-on-a-client)), so this means that the
  client, its network or a proxy between them cannot keep up. The client gets
  new state again as soon as it has caught up.

A message that did go over the connection is delivered like any other: in
order, and again after a resume if its connection dropped first. A game that
needs every client to get a message sends it reliably.

From a client, the core drops the datagrams past 100 a second or 256 KiB a
second, with some room for bursts, and the ones a room has no space for.

## The arena example

[examples/arena](../examples/arena/arena.go) is a real-time game: players
steer on a square plane, each room ticks 20 times a second, and after each
tick it broadcasts every player's position unreliably. Its state for 80
players still fits one datagram. It builds as a game process and as a WASM
module, and each room answers the request `stats` with its own tick
statistics: how many ticks it handled, the intervals between them and how
long it took to handle each.

## Load test

[examples/arena/load](../examples/arena/load/load.go) simulates players: each
connects over TCP, binds UDP, joins a room, and then steers by sending moves
in datagrams at 20 a second while it reads the state datagrams and pings
over TCP. At the end it asks each room for its statistics and, when given
process IDs, reads their CPU time from `/proc` (Linux only).
`cmd/arenaload` runs it, against a server started with the Postgres and
Redis variables from [getting-started.md](getting-started.md#run-the-server):

```sh
mkdir -p /tmp/gs
go build -o /tmp/gs/arena ./examples/arena/cmd/arena
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o /tmp/gs/arena.wasm ./examples/arena/cmd/arena
export MTSERVER_STORE_SOCKET=/tmp/gs/store.sock
export MTSERVER_GAMES='1:arena:spawn:/tmp/gs/arena,2:arena-wasm:wasm:/tmp/gs/arena.wasm'
go run ./cmd/mtserver &

# Game 1 runs as a game process, game 2 as WASM. -pids takes the core's
# process ID and, for game 1, the game process's.
go run ./examples/arena/cmd/arenaload -game 1 -players 200 -room-size 20 -duration 30s -pids <core>,<game>
go run ./examples/arena/cmd/arenaload -game 2 -players 200 -room-size 20 -duration 30s -pids <core>
```

`TestArenaUnderLoad` in `cmd/mtserver` runs a small version of it,
40 players for 2 seconds on each runtime, with loose bounds.

### Results

Measured on 2026-12-03 on one Linux desktop with an 8-core, 16-thread
x86-64 CPU: the core, the arena game process and the load test ran on the
same machine, talking over loopback, with Postgres and Redis from the
development compose stack. The core was built with Go 1.27 and the default
`GOMAXPROCS`. Each player sent 20 moves a second; every room ticked at
20 Hz.

| Runtime | Players | Rooms × players | Ticks per room | Late ticks | Tick interval p99 / max | Tick handling mean / p99 / max | State delivered | CPU per room tick | CPU, share of one core |
|---|---|---|---|---|---|---|---|---|---|
| Process | 200 | 10 × 20 | 20.00/s | 0 | 51.0 / 53.1 ms | 17 / 54 / 255 µs | 100 %, UDP | 1160 µs (core 1062, game 98) | 23 % |
| WASM | 200 | 10 × 20 | 20.00/s | 0 | 51.2 / 55.7 ms | 297 / 525 / 5007 µs | 100 %, UDP | 2154 µs | 43 % |
| Process | 1000 | 50 × 20 | 20.00/s | 0 | 51.1 / 52.9 ms | 19 / 84 / 2136 µs | 100 %, UDP | 871 µs (core 773, game 98) | 87 % |
| WASM | 1000 | 50 × 20 | 20.00/s | 0 | 51.5 / 57.0 ms | 255 / 510 / 4668 µs | 100 %, UDP | 1562 µs | 156 % |
| Process | 200 | 1 × 200 | 20.00/s | 0 | 51.0 / 51.1 ms | 71 / 119 / 200 µs | 100 %, TCP | 14286 µs (core 13721, game 565) | 29 % |
| WASM | 200 | 1 × 200 | 20.00/s | 0 | 53.6 / 54.1 ms | 1715 / 3250 / 5958 µs | 100 %, TCP | 19667 µs | 39 % |

- **Tick rate.** Every run kept 20 ticks a second in every room, with no
  tick more than half an interval late. Players got the state of every
  tick, 50 ms apart at the median.
- **Tick handling** is measured inside the game, from the start of its tick
  handler to its end: applying the moves, moving the players, encoding the
  state and handing the broadcast to the host. For a WASM room the
  broadcast is a host call that the core runs before it returns, so it
  includes the core routing the state to every player; for a game process
  it ends once the broadcast is written to the socket.
- **CPU per room tick** is the CPU time the core and, for a game process,
  the game process used over the run, divided by the ticks of all rooms. It
  is the same measure for both runtimes and includes all of the core's
  work: the players' datagrams in and out, their authentication, the tick
  batches and the game connection or the WASM calls.
- **WASM against process.** For the same rooms, the WASM game cost 1.4 to
  1.9 times the CPU per room tick of the game process, and its tick
  handling took 13 to 25 times as long. That still left most of the 50 ms
  tick free: a room of 20 players took 0.3 ms per tick at the median, and
  the single room of 200 players 1.5 ms at the median and 1.7 ms on
  average, with rare ticks up to 6 ms.
- **Rooms of 200.** The state of 200 players, about 3 KB, does not fit a
  datagram, so it went over TCP; the CPU per room tick there is for one
  room serving 200 players.
