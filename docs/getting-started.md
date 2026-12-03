# Getting started

How to run gopherserver locally, configure it, run the example games and
run the tests. Requires Go and Docker.

## Run the server

`compose.yaml` starts Postgres and Redis for development only; in
production the server takes both from the environment.

```sh
docker compose up -d --wait

export GOPHERSERVER_POSTGRES_URL='postgres://gopherserver:gopherserver@127.0.0.1:55432/gopherserver?sslmode=disable'
export GOPHERSERVER_REDIS_URL='redis://127.0.0.1:56379/0'
go run ./cmd/gopherserver
```

The server applies its database migrations when it starts. It stops on
SIGINT or SIGTERM, telling connected clients to resume their sessions.

## Configuration

Everything is set through environment variables.

| Variable | Default | Meaning |
|---|---|---|
| `GOPHERSERVER_POSTGRES_URL` | required | Postgres connection URL |
| `GOPHERSERVER_REDIS_URL` | required | Redis connection URL |
| `GOPHERSERVER_TCP_ADDR` | `:7300` | Address for clients over TCP |
| `GOPHERSERVER_WS_ADDR` | `:7301` | Address for clients over WebSocket |
| `GOPHERSERVER_UDP_ADDR` | `:7302` | Address for datagrams beside a session |
| `GOPHERSERVER_WS_ORIGINS` | empty | Comma-separated host patterns (such as `game.example.com`) whose browser pages may connect from another origin |
| `GOPHERSERVER_STORE_SOCKET` | off | File path of the Unix socket that serves the store API to game processes; game processes need it |
| `GOPHERSERVER_GAMES` | none | The games to run, comma-separated `id:name:spawn:command`, `id:name:attach:socket` or `id:name:wasm:path` entries ([game-contract.md](game-contract.md#running-games)) |
| `GOPHERSERVER_ADMIN_TOKEN` | off | A secret of at least 16 bytes: clients that log in with it may send admin broadcasts, and the admin API requires it |
| `GOPHERSERVER_ADMIN_ADDR` | off | A loopback address that serves the admin API for game versions ([updates.md](updates.md#admin-api)) |
| `GOPHERSERVER_HANDOVER_SOCKET` | off | Unix socket path for core updates under `gopherserver supervise` ([updates.md](updates.md#updating-the-core)) |
| `GOPHERSERVER_CORE_COMMAND` | the supervisor's own program | The core command the supervisor runs |

## Run an example game and a client

The arena example ([real-time.md](real-time.md#the-arena-example)) is a
real-time game, and `arenaload` is a client that plays it with simulated
players and prints what it measured. With the Postgres and Redis variables
above set:

```sh
mkdir -p /tmp/gs
go build -o /tmp/gs/arena ./examples/arena/cmd/arena
export GOPHERSERVER_STORE_SOCKET=/tmp/gs/store.sock
export GOPHERSERVER_GAMES='1:arena:spawn:/tmp/gs/arena'
go run ./cmd/gopherserver
```

and in another terminal:

```sh
go run ./examples/arena/cmd/arenaload -game 1 -players 20 -room-size 10 -duration 5s
```

The tic-tac-toe example runs the same way, as a game process the server
starts:

```sh
go build -o /tmp/gs/tictactoe ./examples/tictactoe/cmd/tictactoe
export GOPHERSERVER_GAMES='1:tictactoe:spawn:/tmp/gs/tictactoe'
go run ./cmd/gopherserver
```

or, from the same command, as a WASM module the server runs:

```sh
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o /tmp/gs/tictactoe.wasm ./examples/tictactoe/cmd/tictactoe
export GOPHERSERVER_GAMES='1:tictactoe:wasm:/tmp/gs/tictactoe.wasm'
go run ./cmd/gopherserver
```

Clients then create a room with the request `room.create` to game 1 and
play it as [examples/tictactoe](../examples/tictactoe/tictactoe.go)
describes. There is no ready-made tic-tac-toe client; a client speaks the
[protocol](protocol.md) over TCP or WebSocket.

## Run the tests

The integration tests run against the compose stack and skip when their
variable is unset:

```sh
export GOPHERSERVER_TEST_POSTGRES_URL="$GOPHERSERVER_POSTGRES_URL"
export GOPHERSERVER_TEST_REDIS_URL="$GOPHERSERVER_REDIS_URL"
go test -race ./...
```

CI also runs `go vet`, golangci-lint and govulncheck, and vets and lints
the SDK and examples as WASM builds (`GOOS=wasip1 GOARCH=wasm`).
