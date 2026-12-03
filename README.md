# gopherserver

An open-source multiplayer game server written in Go.

**Status:** early development. The core process connects to Postgres and
Redis, applies its database migrations on start, accepts clients over TCP and
WebSocket using its binary protocol, with session resume, and can serve the
store API on a Unix socket; rooms and game runtimes are not built yet. See [docs/architecture.md](docs/architecture.md)
for the design and [docs/protocol.md](docs/protocol.md) for the protocol.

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

Clients connect over TCP on port 7300 and over WebSocket on port 7301. Set
`GOPHERSERVER_TCP_ADDR` and `GOPHERSERVER_WS_ADDR` to listen elsewhere, and
`GOPHERSERVER_WS_ORIGINS` to a comma-separated list of host patterns (such as
`game.example.com`) to let browser pages from other origins connect.
Set `GOPHERSERVER_STORE_SOCKET` to a file path to serve the store API to
games on a Unix socket there; it is off when unset.

Run the tests, including the integration tests against the compose stack:

```sh
export GOPHERSERVER_TEST_POSTGRES_URL="$GOPHERSERVER_POSTGRES_URL"
export GOPHERSERVER_TEST_REDIS_URL="$GOPHERSERVER_REDIS_URL"
go test ./...
```

Integration tests skip when their variable is unset.

## License

[Apache License 2.0](LICENSE)
