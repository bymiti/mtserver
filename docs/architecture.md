# Architecture

> Status: design. Implemented so far: the binary encoding and client
> protocol ([protocol.md](protocol.md)), and in the core process the gateway
> over TCP and WebSocket with session resume and UDP datagrams beside a
> session, the in-process message bus, the router, the room registry with
> the room directory in Redis, the store API on Postgres served over a Unix
> socket, and the game contract ([game-contract.md](game-contract.md)) with
> both runtimes, game processes and WASM modules on wazero, the Go SDK and a
> tic-tac-toe example that builds as either, the lobby ([lobby.md](lobby.md)):
> room settings, room and user variables, messaging and matchmaking, and
> real-time play ([real-time.md](real-time.md)): ticks with batched
> messages, unreliable state over UDP and an arena example with a load
> test, and updates ([updates.md](updates.md)): game versions that load
> beside the running one and drain, managed through a local admin HTTP API,
> and core updates under a supervisor that hand the sockets, sessions and
> rooms to the new core. Nothing feeds presence yet.

gopherserver is a multiplayer game server written in Go. Games plug in and out
at runtime, written in any language, and the server is updated without
dropping players.

## Goals

- **Planned updates cost no downtime.** A new server or game version goes live
  while players stay connected.
- **A crash never loses important data.** Player data, inventory, currency and
  match results are on disk before the game is told they are saved.
  Short-lived match state (positions, the current tick) may be lost in a crash.
- **Games plug in and out at runtime**, in any language.
- **Single node first, built to spread out later.** Every part talks through
  messages and addresses others by ID, so it can move to another machine
  without changing game code.
- **Turn-based and real-time games** both work.

## Non-goals

- Surviving a machine crash or reboot with no interruption. That needs more
  than one node, which comes later.
- Moving a running room between game versions. Running rooms stay on their old
  version until they end (see [Updating a game](#updating-a-game)); the design
  leaves room to add migration later.

## Overview

```
clients ──TCP / WebSocket / UDP── core process
                                    ├─ gateway: connections, sessions, resume
                                    ├─ router: messages to rooms by ID
                                    ├─ room registry: rooms, versions, placement
                                    ├─ lobby: room settings, variables, messages, matchmaking
                                    └─ store API: Postgres and Redis
                                          │
                                  internal message bus
                                          │
                     ┌────────────────────┴────────────────────┐
              game process (any language)               WASM host (wazero)
              many rooms per process                    one instance per room
```

## Core process

- **Gateway** accepts client connections over TCP and WebSocket, and a
  session can bind UDP beside its connection for one-way real-time
  messages, each datagram authenticated with a key of that binding. Each
  session has a resume token, so a client that reconnects continues its session
  instead of starting over. Session resume is part of the protocol from the
  start, because every planned restart relies on it. At shutdown the gateway
  saves each session's message counters and unacknowledged messages to Redis
  next to its token before it tells the client to resume, and the next core
  restores the session when its client resumes. A crash loses that state, and its clients start new sessions.
- **Router** delivers client messages to rooms and room messages to clients.
  Rooms, games and players are always addressed by ID, never by in-memory
  reference.
- **Room registry** knows which rooms exist, which game and game version runs
  each one, where it runs and how many players it has, and lists them in the
  room directory. Room IDs come from a counter in Redis, so they stay unique
  across core restarts.
- **Store API** is the only way a game saves data (see [Data](#data)).
- **Lobby** answers what clients ask the core itself, beside the game:
  room capacity, passwords and owners, room and user variables, public,
  private and admin messages, room lists and quick join
  ([lobby.md](lobby.md)). Rooms keep their settings and variables in
  memory, so they last as long as the room.

## Internal message bus

Every part talks to the others through one bus interface. The single-node build
uses an in-process implementation. A networked implementation can replace it
later, and game code does not change.

## Games

A game is a module that receives events and calls host functions. Both runtimes
share one contract:

- **Events in:** player joined or left, player message, tick, timer, room
  created or closing.
- **Host calls out:** send, broadcast, set timer, log, close room.
- **Store:** a game reads and writes its data through the store API; a game
  process reaches it on its own socket, apart from the game's connection,
  and a WASM module through its own host import, apart from host calls.
- **Encoding:** messages use gopherserver's own binary encoding
  ([protocol.md](protocol.md)), so an SDK for any language is a thin layer
  over it.

[game-contract.md](game-contract.md) specifies the contract, how clients
create and join rooms, and how the core runs game processes and WASM
modules. A game declares its name, version and state version, and whether
it wants ticks.

### Runtimes

| | Game process | WASM module |
|---|---|---|
| Runs as | Its own OS process, listening on its own Unix socket, which the core connects to | A sandboxed instance inside the core, run by [wazero](https://wazero.io) (pure Go, no cgo) |
| Rooms | Many rooms per process | One instance per room |
| Language | Any | Any language that compiles to a WASI preview 1 reactor module (Go, TinyGo, Rust, ...) |
| Best for | Heavy games, languages without WASM support, native libraries | Small games, fast start, strong sandboxing |
| Crash effect | Only that game's rooms; the core starts or reaches the game again | Only that room |

### Ticks

The host drives time. A real-time game asks for a tick rate and gets one tick
event per room per tick, with that tick's one-way player messages batched into
it, so a game process gets one call per tick, not one per message. A turn-based game
asks for no ticks and reacts to messages and timers only. A game sends
state that the next tick replaces unreliably: in UDP datagrams to clients
that bound UDP, dropped rather than waited for when a client is busy.
[real-time.md](real-time.md) has the load test and its numbers for both
runtimes.

## Data

| Store | Holds | Survives a crash |
|---|---|---|
| Postgres | Important data: players, inventory, currency, match results, anything a game saves through the store API | Yes. A store write returns only after Postgres commits it |
| Redis | Session and resume tokens, session state saved across a core restart, presence, the room directory, rate limits, caches | Mostly. It holds nothing that cannot be rebuilt or re-created |
| Game memory | Live match state | No |

The core applies its Postgres migrations, embedded in the binary, when it
starts.

Redis pub/sub or streams are also a candidate for the networked message bus
later.

### Store API

Game processes reach the store over a Unix socket, set by
`GOPHERSERVER_STORE_SOCKET`; WASM games send the same requests through the
core, which answers them in process. The socket carries the protocol's frames and
request, reply and error messages ([protocol.md](protocol.md)) with no
handshake. Each request is answered once its store call has returned, so the
reply to a write means Postgres has committed it. Values are any value of the
binary encoding and read back with the same types.

| Request | Body | Reply |
|---|---|---|
| `store.put` | `game`, `key`, `value` | null |
| `store.get` | `game`, `key` | `value`, or a `not_found` error |
| `store.delete` | `game`, `key` | `deleted` (bool) |
| `player.put` | `id`, `name`, `data` | null |
| `player.get` | `id` | `id`, `name`, `data` |
| `match.put` | `game`, `room` (uint), `players` (strings), `result`, optional `ended_at` (int, Unix ms) | `id` (uint) |
| `match.get` | `id` | `id`, `game`, `room`, `players`, `result`, `ended_at` |

Keys live in a namespace per game name. Player records are shared by every
game. Bad arguments get `bad_request`, an unknown request name `not_found`.

Presence maps each online player to its session, and the room directory
lists each room with its game, game version, location and player count,
by room ID and by game. Both entries expire unless their owner refreshes
them, so a crashed core leaves nothing behind for long.

## Updates

### Updating a game

1. Load the new version next to the old one.
2. New rooms start on the new version.
3. Running rooms stay on the old version until they end.
4. When no room uses the old version, unload it.

A local admin HTTP API loads and unloads versions
([updates.md](updates.md#admin-api)).

Each game module declares a state version. That leaves room to add migration
later: an old version exports its room state, and a new version imports it.

### Updating the core

1. A supervisor starts the new core.
2. The old core stops taking client messages, freezes its rooms and saves
   its sessions, then hands its listening sockets, the sessions and the
   room state to the new one over a Unix socket, so no connection attempt
   is refused.
3. Game processes run outside the core and keep running; the new core
   reconnects to them over their Unix sockets and takes their rooms back.
4. Clients connected to the old core reconnect and resume their sessions with
   their tokens.

WASM rooms live inside the core, so a core update ends them unless they are
drained first. Games that need long-lived rooms through core updates should run
as game processes.

## What this design does not cover yet

- Clustering: membership, room placement across nodes, failure detection.
  Planned with two backends, a built-in one and Kubernetes.
- Moving running rooms between versions or nodes.
- Admin tooling beyond the local admin HTTP API for game versions.
