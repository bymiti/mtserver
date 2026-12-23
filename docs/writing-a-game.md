# Writing a game

A game is a program that handles room events and makes host calls, as
[game-contract.md](game-contract.md) specifies. It runs as a **game
process**, in any language, or as a **WASM module**, in any language that
compiles to a WASI preview 1 reactor. This page shows the path for each;
the contract has every message.

## In Go, with the SDK

The Go SDK in [`sdk/go`](../sdk/go/doc.go) turns the events into method
calls. The steps below make a game in a module of its own, in which players
add to a number until it reaches a goal, and run it both ways.

### 1. Make a module

```sh
mkdir counter && cd counter
go mod init example.com/counter
go get github.com/bymiti/mtserver@v0.2.0-alpha.1
```

Name the version. While it is a prerelease, `@latest` gives the older release
v0.1.0, whose SDK differs from this page.

### 2. Write the game

A game implements `sdk.Game`, which describes itself and starts a
`sdk.RoomHandler` per room. `game.go`:

```go
package main

import sdk "github.com/bymiti/mtserver/sdk/go"

type game struct{}

func (game) Info() sdk.Info {
	return sdk.Info{Name: "counter", Version: "1.0.0", StateVersion: 1}
}

// NewRoom takes the options {goal}, the number to reach.
func (game) NewRoom(r *sdk.Room, options any) (sdk.RoomHandler, error) {
	goal := int64(10)
	if args, _ := options.(map[string]any); args["goal"] != nil {
		n, ok := sdk.Int(args["goal"])
		if !ok || n < 1 {
			return nil, sdk.Errorf(sdk.CodeBadRequest, "goal must be an integer above 0")
		}
		goal = n
	}
	return &room{r: r, goal: goal}, nil
}

// room is one room. The SDK calls its methods one at a time, so they need
// no lock.
type room struct {
	r           *sdk.Room
	goal, total int64
}

// Join answers a new player with where the room stands.
func (rm *room) Join(player string, body any) (any, error) {
	return map[string]any{"goal": rm.goal, "total": rm.total}, nil
}

func (rm *room) Leave(player string) {}

// Message handles the request "add" {n: 1..9}.
func (rm *room) Message(player, name string, body any) (any, error) {
	if name != "add" {
		return nil, sdk.Errorf(sdk.CodeNotFound, "unknown message %q", name)
	}
	args, _ := body.(map[string]any)
	n, ok := sdk.Int(args["n"])
	if !ok || n < 1 || n > 9 {
		return nil, sdk.Errorf(sdk.CodeBadRequest, "add needs {n: 1..9}")
	}
	rm.total += n
	if err := rm.r.Broadcast("total", map[string]any{"player": player, "total": rm.total}); err != nil {
		return nil, err
	}
	if rm.total >= rm.goal {
		return rm.total, rm.r.Close("goal reached")
	}
	return rm.total, nil
}

func (rm *room) Closing(reason string) {}
```

### 3. Add the two main files

One package builds as both kinds of game. `main.go` runs it as a process:

```go
//go:build !wasip1

package main

import (
	"log"

	sdk "github.com/bymiti/mtserver/sdk/go"
)

func main() {
	if err := sdk.Run(game{}); err != nil {
		log.Fatal(err)
	}
}
```

`main_wasip1.go` hands it to the server as a WASM module. The file's name
limits it to WASM builds, and its `main` never runs:

```go
package main

import sdk "github.com/bymiti/mtserver/sdk/go"

func init() { sdk.Register(game{}) }

func main() {}
```

### 4. Build and run it

Build the game either way, or both:

```sh
go build -o counter .
GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o counter.wasm .
```

The server needs Postgres and Redis, with `MTSERVER_POSTGRES_URL` and
`MTSERVER_REDIS_URL` set as in
[getting-started.md](getting-started.md#run-the-server). Then name the game in
`MTSERVER_GAMES`, as a process:

```sh
export MTSERVER_STORE_SOCKET=/tmp/counter-store.sock
export MTSERVER_GAMES="1:counter:spawn:$PWD/counter"
go run github.com/bymiti/mtserver/cmd/mtserver@v0.2.0-alpha.1
```

or as a WASM module:

```sh
export MTSERVER_GAMES="1:counter:wasm:$PWD/counter.wasm"
go run github.com/bymiti/mtserver/cmd/mtserver@v0.2.0-alpha.1
```

- `1` is the game's ID, which clients ask for. IDs and names must each be
  unique in the list.
- `counter` must be the name that the game's `Info` declares.
- What follows `spawn:` is the path of a program, and nothing else. It takes
  no arguments, and it cannot contain a comma, which separates games.
- Settings go through the environment: a process gets the server's
  environment, without the server's own secrets. A WASM module gets only its
  name, in `MTSERVER_GAME_NAME`, so build its settings in.

### 5. Play it

The [JavaScript client](../sdk/js/README.md) plays the game from a browser or
from Node:

```js
import { connect } from './src/index.js'; // the client's src folder

const client = await connect('ws://localhost:7301');
const { room, joined } = await client.createRoom(1, { options: { goal: 5 } });
console.log(joined); // { goal: 5, total: 0 }
room.on('message', ({ name, body }) => console.log(name, body));
room.on('closed', ({ reason }) => console.log('closed:', reason));
const closed = new Promise((resolve) => room.on('closed', resolve));
await room.request('add', { n: 2 });
await room.request('add', { n: 3 });
await closed; // closed: goal reached
client.close();
```

## Values in Go

Options, message bodies and stored values are of type `any`. What arrives in
one, and what a game may send or store, is:

| Value | Arrives as | Accepted from a game |
|---|---|---|
| Nothing | `nil` | `nil` |
| Boolean | `bool` | `bool` |
| Integer | `int64` or `uint64` | every built-in integer type |
| Float | `float32` or `float64` | `float32`, `float64` |
| Text | `string` | `string`, valid UTF-8 |
| Bytes | `[]byte` | `[]byte` |
| List | `[]any` | `[]any` |
| Map | `map[string]any` | `map[string]any` |

- **Nothing else can be sent**: not a struct, a `[]string`, a
  `map[string]int` or a type of your own such as `type Mark string`. A
  message with one fails with `sdk.ErrUnsendable`. An answer with one reaches
  the client as the `internal` error "the game's answer could not be sent; see
  the game's log", and the log names the cause.
- **Numbers.** A client may send the same number as a signed integer, an
  unsigned integer or a float; JavaScript sends 3.0 as an integer. `sdk.Int`
  and `sdk.Uint` read an integer of either type and refuse a float, even 3.0.
  `sdk.Float` reads a number of any type. Each reports whether it could.
- **Check what clients send.** Use the two-value form of a type assertion,
  `args, ok := body.(map[string]any)`. The one-value form panics when a client
  sends something else.

## What the SDK offers

- `Room` offers the host calls: `Send`, `Broadcast`, their unreliable
  forms, `SetTimer`, `CancelTimer`, `SetVars`, `Close`, `Log`, and `Store`
  for the store API.
- **Host calls work from the first `Join` on**, which is the creator's. In
  `NewRoom` the room is not open yet, so all but `Log` and `Store` fail with
  `sdk.ErrNotOpen`. Set the room's first variables and timers in that `Join`.
- **Make host calls from the handler's methods** where you can. While a new
  core takes over from a running one, a call from a goroutine of the game's
  own can be lost although it returned no error
  ([game-contract.md](game-contract.md#core-updates)).
- The names of messages to players must not start with `room.` or `user.`,
  which are the server's; sending one fails with a `bad_request` error.
- `Join` gets the ID of an anonymous session and the body the client joined
  with. A game that must know who plays checks a signed token in that body
  ([game-contract.md](game-contract.md#identifying-players)).
- A room handler that sets timers also implements `sdk.TimerHandler`. A
  game with ticks sets `Info.Tick` and implements `sdk.TickHandler`; its
  players' one-way messages then arrive batched in each tick.
- A handler error of type `*sdk.Error`, such as `sdk.Errorf` makes, reaches
  the client with its code. Any other error is logged, and the client gets
  `internal`.

## Sending a lot of state

A client has to acknowledge every reliable message, and one that falls too
far behind loses its session ([protocol.md](protocol.md#limits-on-a-client)).
For state that changes all the time:

- send one message per tick with everything in it, not one per change;
- use `SendUnreliable` or `BroadcastUnreliable` when the next message replaces
  this one. The server drops such a message for a client that cannot keep up
  ([real-time.md](real-time.md#udp));
- keep the reliable forms for what every client must get, such as a result.

The other direction has a limit too. The server takes 100 messages a second
from a client, with short bursts above that, and slows down one that sends
more, until it refuses messages
([protocol.md](protocol.md#limits-on-a-client)). Have the client combine its
inputs, for example into one message per tick, rather than send one for every
mouse move or drawn frame.

## Saving data

`Store().Get` and `Store().Put` each work on their own, with nothing that
joins them. When two rooms read a value, change it and write it back, the
later write replaces the earlier one, and that change is lost. Rooms run at
the same time, in different processes too while a new version of the game
replaces an old one, so a lock in the game does not always help. Give each
room or match keys of its own, and record results with `RecordMatch`, which
always adds a new record.

## When a game panics

A panic in a room handler ends that room and no other, in a game process as
in a WASM module. The players get `room.closed` with reason `game_lost`, a
request being handled fails with `internal`, `Closing` is not called, and the
game's log has the panic with its stack. In a game process, some failures
reach further:

- A panic in a goroutine that the game started itself ends the process, and
  with it every room. Recover in such a goroutine.
- A panic while the game holds a lock that rooms share can block the other
  rooms for good. Unlock with `defer`.
- Go's fatal errors are not panics and cannot be recovered from, so they end
  the process. The likely one is two rooms using the same map at the same
  time while one writes to it. Guard what rooms share with a lock.

## Example games

[examples/tictactoe](../examples/tictactoe/tictactoe.go) is a turn-based
game with timers and saved match results, which can be played
[in a browser](../examples/README.md#tic-tac-toe-in-a-browser), and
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
