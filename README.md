# mtserver

An open-source multiplayer game server written in Go. Games plug in at
runtime, written in any language, as separate processes or WASM modules;
clients connect over TCP, WebSocket and UDP; and both games and the server
itself update without ending players' sessions or matches. Important data
goes to Postgres, sessions and the room directory to Redis.

mtserver is inspired by SmartFoxServer. It uses its own protocol and code;
SmartFoxServer is a product of gotoAndPlay, and this project is not affiliated
with or endorsed by them.

## Quick start

Requires Go and Docker. Start Postgres and Redis (for development only) and
the server with the arena example game:

```sh
docker compose up -d --wait

export MTSERVER_POSTGRES_URL='postgres://mtserver:mtserver@127.0.0.1:55432/mtserver?sslmode=disable'
export MTSERVER_REDIS_URL='redis://127.0.0.1:56379/0'
mkdir -p /tmp/gs
go build -o /tmp/gs/arena ./examples/arena/cmd/arena
export MTSERVER_STORE_SOCKET=/tmp/gs/store.sock
export MTSERVER_GAMES='1:arena:spawn:/tmp/gs/arena'
go run ./cmd/mtserver
```

In another terminal, play it with 20 simulated clients for 5 seconds:

```sh
go run ./examples/arena/cmd/arenaload -game 1 -players 20 -room-size 10 -duration 5s
```

## Docs

- [Getting started](docs/getting-started.md): configuration, the examples
  and the tests
- [Architecture](docs/architecture.md): the design
- [Protocol](docs/protocol.md): what clients speak
- [Writing a game](docs/writing-a-game.md), in Go or any other language,
  and the [game contract](docs/game-contract.md)
- [JavaScript client](sdk/js/README.md), for browsers and Node
- [Lobby](docs/lobby.md): rooms, variables, messaging and matchmaking
- [Real-time play](docs/real-time.md): ticks, UDP and load test results
- [Updates](docs/updates.md): game versions and core updates
- [Known issues](docs/known-issues.md)

## License

[Apache License 2.0](LICENSE)
