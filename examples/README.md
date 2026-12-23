# Examples

Example games for mtserver, built with the Go SDK in `sdk/go`. Each
example lives in its own folder, with its game logic in a package and a
command under `cmd/`, which builds as a game process or, with
`GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared`, as a WASM module.
[docs/writing-a-game.md](../docs/writing-a-game.md) starts a game in a module
of its own.

- [tictactoe](tictactoe): a turn-based game for two players, with a turn
  timer, match results saved in the store, and a page to play it in a browser.
- [arena](arena): a real-time game where players steer on a plane, with
  ticks at 20 Hz, state sent over UDP, and a load test in
  [arena/load](arena/load) run by `cmd/arenaload`. The load test uses
  mtserver's internal packages, so it works only inside this repository. Copy
  the game, not the load test, into a module of your own.

## Tic-tac-toe in a browser

[tictactoe/web](tictactoe/web) is a page of plain HTML, CSS and JavaScript
that plays through the [JavaScript client](../sdk/js/README.md). From the root
of the repository, with Postgres and Redis running and their variables set as in
[getting-started.md](../docs/getting-started.md#run-the-server), start the
server with the game as game 1:

```sh
mkdir -p /tmp/gs
go build -o /tmp/gs/tictactoe ./examples/tictactoe/cmd/tictactoe
export MTSERVER_STORE_SOCKET=/tmp/gs/store.sock
export MTSERVER_GAMES='1:tictactoe:spawn:/tmp/gs/tictactoe'
export MTSERVER_WS_ORIGINS='localhost:8080'
go run ./cmd/mtserver
```

and serve the page in another terminal:

```sh
go run ./examples/tictactoe/cmd/tictactoe-web
```

Open <http://localhost:8080> in two windows and press Play in both. **Drop
connection** cuts the connection in the middle of a match, and the page shows
the client resume its session: moves made meanwhile, by either player, still
arrive.

- `MTSERVER_WS_ORIGINS` lets the page connect, as it comes from another origin
  than the server. It must match the host and port in the browser's address
  bar, so `http://127.0.0.1:8080` is refused when it says `localhost:8080`.
- The page connects to `ws://localhost:7301`. For another server, add its
  address: `http://localhost:8080/?server=ws://localhost:9301`.
- `tictactoe-web` takes `-addr`, the address to listen on, and `-root`, the
  checkout to serve from when that is not the current directory.
