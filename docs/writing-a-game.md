# Writing a game

A game is a program that handles room events and makes host calls, as
[game-contract.md](game-contract.md) specifies. It runs as a **game
process**, in any language, or as a **WASM module**, in any language that
compiles to a WASI preview 1 reactor. This page shows the path for each;
the contract has every message.

## In Go, with the SDK

The Go SDK in [`sdk/go`](../sdk/go/doc.go) turns the events into method
calls. A game implements `sdk.Game`, which describes itself and starts a
`sdk.RoomHandler` per room:

```go
type game struct{}

func (game) Info() sdk.Info {
	return sdk.Info{Name: "echo", Version: "1.0.0", StateVersion: 1}
}

func (game) NewRoom(r *sdk.Room, options any) (sdk.RoomHandler, error) {
	return &room{r: r}, nil
}

type room struct{ r *sdk.Room }

func (rm *room) Join(player string, body any) (any, error) { return nil, nil }
func (rm *room) Leave(player string)                       {}
func (rm *room) Closing(reason string)                     {}

func (rm *room) Message(player, name string, body any) (any, error) {
	return nil, rm.r.Broadcast(name, body)
}
```

- `Room` offers the host calls: `Send`, `Broadcast`, their unreliable
  forms for state the next tick replaces, `SetTimer`, `CancelTimer`,
  `SetVars`, `Close`, `Log`, and `Store` for the store API.
- The names of messages to players must not start with `room.` or `user.`,
  which are the server's; sending one fails with a `bad_request` error.
- `Join` gets the ID of an anonymous session and the body the client joined
  with. A game that must know who plays checks a signed token in that body
  ([game-contract.md](game-contract.md#identifying-players)).
- A client may send the same number as a signed integer, an unsigned integer
  or a float. `sdk.Int`, `sdk.Uint` and `sdk.Float` read a number from a body
  whichever it is.
- A room handler that sets timers also implements `sdk.TimerHandler`. A
  game with ticks sets `Info.Tick` and implements `sdk.TickHandler`; its
  players' one-way messages then arrive batched in each tick.
- A handler error of type `*sdk.Error` reaches the client with its code.

As a game process, `main` calls `sdk.Run(game{})`, in a file built for
every target but `wasip1` (`//go:build !wasip1`). The same package builds
as a WASM module when a `_wasip1.go` file registers the game from `init`:

```go
func init() { sdk.Register(game{}) }

func main() {}
```

```sh
go build -o mygame ./cmd/mygame
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o mygame.wasm ./cmd/mygame
```

[examples/tictactoe](../examples/tictactoe/tictactoe.go) is a turn-based
game with timers and saved match results, and
[examples/arena](../examples/arena/arena.go) a real-time game with ticks
and UDP state. Both build either way.

## In another language

Go is the only language with an SDK so far. A game in another language
speaks the contract directly:

1. Encode and decode frames and messages in mtserver's binary
   encoding ([protocol.md](protocol.md)).
2. **As a game process:** listen on the Unix socket named by
   `MTSERVER_GAME_SOCKET`. The core connects, asks `game.describe`,
   and then sends room events, which the game answers as the contract
   says. Reach the store on the socket named by
   `MTSERVER_STORE_SOCKET` ([architecture.md](architecture.md#store-api)).
   Survive core updates by handling `room.sync`, `game.detach` and
   `game.attach` ([game-contract.md](game-contract.md#core-updates)).
3. **As a WASM module:** export `_initialize` and `mtserver_event`, and
   import `recv`, `send` and `store` from module `mtserver`
   ([game-contract.md](game-contract.md#wasm-modules)). One instance runs
   per room.

Then add the game to `MTSERVER_GAMES`
([game-contract.md](game-contract.md#running-games)), or load it as a new
version of a running game through the admin API
([updates.md](updates.md#admin-api)).
