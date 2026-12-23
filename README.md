# mtserver

An open-source multiplayer game server written in Go. Games plug in at
runtime, written in any language, as separate processes or WASM modules;
clients connect over TCP, WebSocket and UDP; and both games and the server
itself update without ending players' sessions or matches. Important data
goes to Postgres, sessions and the room directory to Redis.

mtserver is inspired by SmartFoxServer. It uses its own protocol and code;
SmartFoxServer is a product of gotoAndPlay, and this project is not affiliated
with or endorsed by them.

## Status

**Alpha.** Use it to try things out and to build a game against, not yet for
players you cannot afford to lose. It runs on a single node, has no player
accounts and no built-in TLS, and its limits and JavaScript client are new
([known issues](docs/known-issues.md)). Any interface may still change between
prereleases; the [changelog](CHANGELOG.md) lists each break, and
[compatibility](docs/compatibility.md) says what to expect.

Name the exact version, because `@latest` and the image tag `latest` still give
the older 0.1.0, which these pages do not describe:

| | |
|---|---|
| Go SDK | `go get github.com/bymiti/mtserver@v0.2.0-alpha.1` |
| Server image | `ghcr.io/bymiti/mtserver:0.2.0-alpha.1` |
| JavaScript client | `mtserver-client-0.2.0-alpha.1.tgz`, attached to the [release](https://github.com/bymiti/mtserver/releases); it is not on npm |

## Quick start

Play tic-tac-toe against yourself in two browser tabs. Requires Git, Go and
Docker. Start Postgres and Redis (for development only), build two example
games and run the server with both:

```sh
git clone https://github.com/bymiti/mtserver.git
cd mtserver
docker compose up -d --wait

mkdir -p /tmp/gs
go build -o /tmp/gs/ ./examples/tictactoe/cmd/tictactoe ./examples/arena/cmd/arena
export MTSERVER_POSTGRES_URL='postgres://mtserver:mtserver@127.0.0.1:55432/mtserver?sslmode=disable'
export MTSERVER_REDIS_URL='redis://127.0.0.1:56379/0'
export MTSERVER_STORE_SOCKET=/tmp/gs/store.sock
export MTSERVER_GAMES='1:tictactoe:spawn:/tmp/gs/tictactoe,2:arena:spawn:/tmp/gs/arena'
export MTSERVER_WS_ORIGINS='localhost:8080'
go run ./cmd/mtserver
```

In another terminal, in the same directory, serve the page:

```sh
go run ./examples/tictactoe/cmd/tictactoe-web
```

Open <http://localhost:8080> in two tabs and press Play in both.
[examples/README.md](examples/README.md#tic-tac-toe-in-a-browser) says more
about the page, such as how to cut a connection in the middle of a match.

The other game, the arena, is a real-time one. Play it from a third terminal
with 20 simulated clients for 5 seconds:

```sh
go run ./examples/arena/cmd/arenaload -game 2 -players 20 -room-size 10 -duration 5s
```

Stop the server with Ctrl+C, and the databases with `docker compose down`.

## Docs

Run it:

- [Getting started](docs/getting-started.md): configuration, the examples
  and the tests
- [Self-hosting](docs/self-hosting.md): Docker Compose, TLS, the admin API and
  updates, for a server with real players
- [Updates](docs/updates.md): game versions and core updates
- [Known issues](docs/known-issues.md)

Build on it:

- [Writing a game](docs/writing-a-game.md), in Go or any other language,
  and the [game contract](docs/game-contract.md)
- [JavaScript client](sdk/js/README.md), for browsers and Node
- [Protocol](docs/protocol.md): what clients speak
- [Lobby](docs/lobby.md): rooms, variables, messaging and matchmaking
- [Real-time play](docs/real-time.md): ticks, UDP and load test results
- [Compatibility](docs/compatibility.md): what may change between versions

The project:

- [Architecture](docs/architecture.md): the design
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md) and [reporting a vulnerability](SECURITY.md)

## License

[Apache License 2.0](LICENSE)
