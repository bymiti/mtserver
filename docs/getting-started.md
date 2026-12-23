# Getting started

How to run mtserver locally, configure it, run the example games and
run the tests. Requires Go and Docker. To run it for real players, see
[self-hosting.md](self-hosting.md).

## Run the server

`compose.yaml` starts Postgres and Redis for development only; in
production the server takes both from the environment.

```sh
docker compose up -d --wait

export MTSERVER_POSTGRES_URL='postgres://mtserver:mtserver@127.0.0.1:55432/mtserver?sslmode=disable'
export MTSERVER_REDIS_URL='redis://127.0.0.1:56379/0'
go run ./cmd/mtserver
```

The server applies its database migrations when it starts. It stops on
SIGINT or SIGTERM, telling connected clients to resume their sessions.

## Commands

| Command | What it does |
|---|---|
| `mtserver` | Runs the server core |
| `mtserver supervise` | Runs a core and replaces it with a new one on SIGHUP ([updates.md](updates.md#updating-the-core)) |
| `mtserver health` | Asks the server at `MTSERVER_WS_ADDR` for `/healthz`, on the loopback address when it listens on every interface. Exits with 0 when the server answers 200 within 3 seconds, and with 1 otherwise. The container image uses it as its health check |
| `mtserver version` | Prints the version of mtserver and of Go; `--version` does the same |
| `mtserver help` | Prints the commands; `-h` and `--help` do the same |

Any other argument prints the commands and exits with 2, without starting
anything. The version is also on the `mtserver started` log line.

The supervisor does not restart a core that exits by itself, such as after a
crash: it exits too, with status 1. Run it under systemd or a container
restart policy, which starts it again.

## Configuration

Everything is set through environment variables.

| Variable | Default | Meaning |
|---|---|---|
| `MTSERVER_POSTGRES_URL` | required | Postgres connection URL |
| `MTSERVER_REDIS_URL` | required | Redis connection URL |
| `MTSERVER_TCP_ADDR` | `:7300` | Address for clients over TCP |
| `MTSERVER_WS_ADDR` | `:7301` | Address for clients over WebSocket |
| `MTSERVER_UDP_ADDR` | `:7302` | Address for datagrams beside a session |
| `MTSERVER_WS_ORIGINS` | empty | Comma-separated host patterns (such as `game.example.com`) whose browser pages may connect from another origin. The port is part of the match, so pages from a local development server need `localhost:*` ([protocol.md](protocol.md#connecting-over-websocket)) |
| `MTSERVER_STORE_SOCKET` | off | File path of the Unix socket that serves the store API to game processes; game processes need it |
| `MTSERVER_GAMES` | none | The games to run, comma-separated `id:name:spawn:command`, `id:name:attach:socket` or `id:name:wasm:path` entries ([game-contract.md](game-contract.md#running-games)) |
| `MTSERVER_ADMIN_TOKEN` | off | A secret of at least 16 bytes: clients that log in with it may send admin broadcasts, and the admin API requires it |
| `MTSERVER_ADMIN_ADDR` | off | A loopback address that serves the admin API for game versions ([updates.md](updates.md#admin-api)) |
| `MTSERVER_HANDOVER_SOCKET` | off | Unix socket path for core updates under `mtserver supervise` ([updates.md](updates.md#updating-the-core)) |
| `MTSERVER_CORE_COMMAND` | the supervisor's own program | The core command the supervisor runs |
| `MTSERVER_LOG_LEVEL` | `info` | The least severe messages to log: `debug`, `info`, `warn` or `error`. `debug` includes each session that starts or resumes. Any other value stops the server at startup |

A game process the server starts inherits its environment, except the
variables that hold credentials or concern only the core
([game-contract.md](game-contract.md#running-games)).

### Limits

These variables bound what clients can make the server hold and do. Each is a
whole number, and any other value stops the server at startup.

| Variable | Default | What it limits | What it protects |
|---|---|---|---|
| `MTSERVER_MAX_FRAME` | `65536` | Bytes in one message from a client, from 4096 to 16777216 | The memory and time one message costs |
| `MTSERVER_MAX_CONNS` | `10000` | Client connections at once, over TCP and WebSocket together | File descriptors and memory |
| `MTSERVER_MAX_SESSIONS` | `20000` | Sessions at once, with those whose client may still resume | Memory, and entries in Redis |
| `MTSERVER_MESSAGE_RATE` | `100` | Messages a second on one connection, with bursts of twice that. WebSocket's own ping and pong frames count too. The server reads a faster client more slowly, and refuses messages with `rate_limited` once one that stays over the rate falls behind ([protocol.md](protocol.md#limits-on-a-client)) | CPU time, and the games |
| `MTSERVER_BYTE_RATE` | `262144` | Bytes a second on one connection, with bursts of four times that. A message counts with its size before or after decompression, whichever is larger | CPU time and traffic |
| `MTSERVER_REPLAY_MEMORY_MB` | `512` | MiB of messages kept for clients that have not acknowledged them, over all sessions. Past it, the sessions that hold the most end | Memory |
| `MTSERVER_MAX_ROOMS` | `10000` | Rooms open at once, over all games | The memory of the core and the games |
| `MTSERVER_MAX_WASM_ROOMS` | `256` | Rooms of WASM games open at once, over all of them. They count towards `MTSERVER_MAX_ROOMS` too | The memory of the core, where each such room runs |
| `MTSERVER_MAX_ROOMS_PER_SESSION` | `8` | Rooms a client may be in and still create another | One client using up the other room limits |
| `MTSERVER_WASM_MEMORY_MB` | `64` | MiB of memory of one WASM room, from 1 to 4096 | The memory of the core |

`0` turns a limit off, except for `MTSERVER_MAX_FRAME` and
`MTSERVER_WASM_MEMORY_MB`, which have to have one. What a client sees at each
limit is in [protocol.md](protocol.md#limits-on-a-client) and, for rooms, in
[lobby.md](lobby.md#limits-on-rooms). Nothing is limited per IP address
([known-issues.md](known-issues.md)).

**Memory for WASM rooms.** A room of a small game written in Go, the
tic-tac-toe example, took about 6.3 MiB, so 256 of them need about 1.6 GiB. The
worst case is `MTSERVER_MAX_WASM_ROOMS` times `MTSERVER_WASM_MEMORY_MB`, which
is 16 GiB with the defaults. On a small machine, or for games you did not
write, lower one or both until that fits in memory. A module that needs more
memory than allowed does not load, and the error in the log names the
variable. A room that grows past it closes with `game_lost`.

## Run an example game and a client

The arena example ([real-time.md](real-time.md#the-arena-example)) is a
real-time game, and `arenaload` is a client that plays it with simulated
players and prints what it measured. With the Postgres and Redis variables
above set:

```sh
mkdir -p /tmp/gs
go build -o /tmp/gs/arena ./examples/arena/cmd/arena
export MTSERVER_STORE_SOCKET=/tmp/gs/store.sock
export MTSERVER_GAMES='1:arena:spawn:/tmp/gs/arena'
go run ./cmd/mtserver
```

and in another terminal:

```sh
go run ./examples/arena/cmd/arenaload -game 1 -players 20 -room-size 10 -duration 5s
```

The tic-tac-toe example runs the same way, as a game process the server
starts, and has a page to play it
[in a browser](../examples/README.md#tic-tac-toe-in-a-browser):

```sh
go build -o /tmp/gs/tictactoe ./examples/tictactoe/cmd/tictactoe
export MTSERVER_GAMES='1:tictactoe:spawn:/tmp/gs/tictactoe'
go run ./cmd/mtserver
```

or, from the same command, as a WASM module the server runs:

```sh
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o /tmp/gs/tictactoe.wasm ./examples/tictactoe/cmd/tictactoe
export MTSERVER_GAMES='1:tictactoe:wasm:/tmp/gs/tictactoe.wasm'
go run ./cmd/mtserver
```

Clients then create a room with the request `room.create` to game 1 and
play it as [examples/tictactoe](../examples/tictactoe/tictactoe.go)
describes. The [JavaScript client](../sdk/js/README.md) does this from a
browser or Node; any other client speaks the [protocol](protocol.md) over TCP
or WebSocket.

To make a game of your own, follow [writing-a-game.md](writing-a-game.md).

## Run the tests

The integration tests run against the compose stack and skip when their
variable is unset:

```sh
export MTSERVER_TEST_POSTGRES_URL="$MTSERVER_POSTGRES_URL"
export MTSERVER_TEST_REDIS_URL="$MTSERVER_REDIS_URL"
go test -race ./...
```

The JavaScript client has its own checks, which need Node 22 or later:

```sh
cd sdk/js
npm ci
npm run lint
npm test
```

Its test against a real server is skipped unless `MTSERVER_TEST_WS_URL` holds
the WebSocket address of a server that runs the tic-tac-toe example as game 1,
such as `ws://127.0.0.1:7301`.

CI also runs `go vet`, golangci-lint and govulncheck, and vets and lints
the SDK and examples as WASM builds (`GOOS=wasip1 GOARCH=wasm`).
