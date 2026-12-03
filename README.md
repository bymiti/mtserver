# gopherserver

An open-source multiplayer game server written in Go.

**Status:** early development. The core process connects to Postgres and
Redis, applies its database migrations on start, accepts clients over TCP and
WebSocket using its binary protocol, with session resume and UDP datagrams
for real-time messages, serves the store API on a Unix socket, and runs
games written with the Go SDK in `sdk/go`, as separate processes or as WASM
modules with one instance per room. Games load new versions while their
running matches finish on the old one, and the core updates in place under
a supervisor without dropping clients or matches. See
[docs/architecture.md](docs/architecture.md) for the design,
[docs/protocol.md](docs/protocol.md) for the client protocol,
[docs/game-contract.md](docs/game-contract.md) for the game contract,
[docs/lobby.md](docs/lobby.md) for rooms, variables, messaging and
matchmaking, [docs/real-time.md](docs/real-time.md) for ticks, UDP and
load test results, and [docs/updates.md](docs/updates.md) for game and core
updates.

gopherserver is inspired by SmartFoxServer. It uses its own protocol and code;
SmartFoxServer is a product of gotoAndPlay, and this project is not affiliated
with or endorsed by them.

## Quick start

Requires Go and Docker.

```sh
docker compose up -d --wait   # Postgres and Redis for development only

export GOPHERSERVER_POSTGRES_URL='postgres://gopherserver:gopherserver@127.0.0.1:55432/gopherserver?sslmode=disable'
export GOPHERSERVER_REDIS_URL='redis://127.0.0.1:56379/0'
go run ./cmd/gopherserver
```

Clients connect over TCP on port 7300 and over WebSocket on port 7301, and
send datagrams to UDP port 7302. Set `GOPHERSERVER_TCP_ADDR`,
`GOPHERSERVER_WS_ADDR` and `GOPHERSERVER_UDP_ADDR` to listen elsewhere, and
`GOPHERSERVER_WS_ORIGINS` to a comma-separated list of host patterns (such as
`game.example.com`) to let browser pages from other origins connect.
Set `GOPHERSERVER_STORE_SOCKET` to a file path to serve the store API to
games on a Unix socket there; it is off when unset.
Set `GOPHERSERVER_ADMIN_TOKEN` to a secret of at least 16 bytes to let
clients that log in with it send admin broadcasts, and
`GOPHERSERVER_ADMIN_ADDR` to a loopback address to serve the admin API for
game versions there. Run `gopherserver supervise` with
`GOPHERSERVER_HANDOVER_SOCKET` set to update the core on SIGHUP; see
[docs/updates.md](docs/updates.md).

To run the tic-tac-toe example as a game process the server starts:

```sh
mkdir -p /tmp/gs
go build -o /tmp/gs/tictactoe ./examples/tictactoe/cmd/tictactoe
export GOPHERSERVER_STORE_SOCKET=/tmp/gs/store.sock
export GOPHERSERVER_GAMES='1:tictactoe:spawn:/tmp/gs/tictactoe'
go run ./cmd/gopherserver
```

Or, from the same command, as a WASM module the server runs:

```sh
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o /tmp/gs/tictactoe.wasm ./examples/tictactoe/cmd/tictactoe
export GOPHERSERVER_GAMES='1:tictactoe:wasm:/tmp/gs/tictactoe.wasm'
go run ./cmd/gopherserver
```

Clients then create a room with the request `room.create` to game 1 and
play it as [examples/tictactoe](examples/tictactoe/tictactoe.go) describes.
`GOPHERSERVER_GAMES` takes comma-separated `id:name:spawn:command`,
`id:name:attach:socket` and `id:name:wasm:path` entries;
[docs/game-contract.md](docs/game-contract.md) explains them.

Run the tests, including the integration tests against the compose stack:

```sh
export GOPHERSERVER_TEST_POSTGRES_URL="$GOPHERSERVER_POSTGRES_URL"
export GOPHERSERVER_TEST_REDIS_URL="$GOPHERSERVER_REDIS_URL"
go test ./...
```

Integration tests skip when their variable is unset.

## License

[Apache License 2.0](LICENSE)
