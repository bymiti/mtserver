# mtserver JavaScript client

Plays games on an [mtserver](../../README.md) server from a browser or from
Node 22 and later. It has no dependencies, and it reconnects and resumes the
session by itself when the connection drops. The package is not on npm yet:
download `mtserver-client-<version>.tgz` from a
[release](https://github.com/bymiti/mtserver/releases) and run `npm install`
with its path, or copy or serve the `src` folder.

## Quick start

With the tic-tac-toe example running as game 1
([how to run it](../../docs/getting-started.md#run-an-example-game-and-a-client)):

```js
import { connect } from 'mtserver-client'; // or './src/index.js'

const client = await connect('ws://localhost:7301');
const { room, joined } = await client.quickJoin(1, { create: { capacity: 2 } });
console.log('you play', joined.mark);

room.on('message', ({ name, body }) => console.log(name, body));
room.on('closed', ({ reason }) => console.log('closed:', reason));

await room.request('move', { cell: 4 }); // fails until it is your turn
```

A page may connect from another origin than the server's only when
`MTSERVER_WS_ORIGINS` on the server allows it.

## Client

`connect(url, options)` resolves to a client. The options are `client` (your
program's name and version), `maxFrame` (the largest message to accept, 1 MiB
by default), `requestTimeoutMs` (15 000 by default) and `WebSocket` (a class
to use in place of the global one).

| Member | |
|---|---|
| `session` | The session's ID, which is the player's name in games |
| `state` | `open`, `resuming` or `closed` |
| `createRoom(game, {options, capacity, password, vars})` | Creates a room and resolves to `{room, joined}`, `joined` being the game's answer |
| `joinRoom(id, {password, body})` | Joins a room; the same result |
| `quickJoin(game, {filters, create, join})` | Joins an open room, or creates one from `create`, which takes what `createRoom` does |
| `listRooms(game, {filters, after, limit})` | Resolves to an array of room summaries |
| `request(target, name, body)` | Resolves to the answer's body. The target is `null` for the server, `{room: id}` or `{game: id}` |
| `send(target, name, body)` | Sends a one-way message |
| `close()` | Ends the session |
| `on(event, fn)` | Adds a listener and returns a function that removes it |

| Client event | Argument |
|---|---|
| `state` | The new state |
| `message` | `{target, name, body}`, from the server itself or from a room without a `Room` object |
| `error` | An `MtError`, when a one-way message failed, and then its target |
| `close` | `{reason, error}` once the session has ended; `error` is null after `close()` |

[docs/lobby.md](../../docs/lobby.md) describes the requests the server
answers, such as `room.info` and `user.vars.set`.

## Room

A room has an `id`, `request(name, body)`, `send(name, body)`, `leave()` and
`on(event, fn)` with these events:

| Room event | Argument |
|---|---|
| `message` | `{name, body}` |
| `error` | An `MtError`, when a one-way message to the room failed |
| `closed` | `{reason}`, when the room closed, or `session_lost` when the session ended |

A game often sends messages while a player is still joining. The room keeps
its events until you add the first listener, and delivers them once the
current code has finished, so add all listeners together, right after you get
the room. A room that never gets a listener keeps every event in memory.

## When the connection drops

The state becomes `resuming`, and the client connects again on its own.
Requests and messages sent meanwhile wait, and nothing is lost or repeated.
When the server no longer has the session, or cannot be reached within its
resume window, the session ends: `close` fires, every waiting request fails
with `session_lost`, and the rooms are gone. The client never starts a new
session by itself; call `connect` again.

A request that fails with `timeout` may still reach the game. When a join
does so, the client leaves that room as soon as the answer comes.

## Errors

Failures are `MtError` objects with `code`, `message` and `details`. Codes
from the server, such as `forbidden`, are in
[docs/protocol.md](../../docs/protocol.md#errors). The client adds:

| Code | Meaning |
|---|---|
| `connection_failed` | `connect` could not reach the server. Browsers do not say why |
| `session_lost` | The session has ended; `details.reason` says why |
| `timeout` | No answer came in time |
| `backpressure` | Over 4 MiB would be waiting for the server to acknowledge it |
| `frame_too_large` | The message is larger than the server accepts |
| `unsupported_frame` | The server sent a compressed frame |

A body that cannot be encoded throws a `TypeError` or a `RangeError`.

## Values

| JavaScript | On the wire |
|---|---|
| An integer Number in the safe range | int |
| Any other Number, and -0 | float64 |
| A BigInt | int, or uint when only that holds it |
| `Uint8Array` | bytes |
| A plain object | map, without its `undefined` entries |
| An array, a string, a boolean, `null` | the same |

An integer Number outside the safe range throws, since it may already have
lost digits; use a BigInt. A game that is strict about types may want another
one: `int(n)`, `uint(n)`, `f32(n)` and `f64(n)` choose it.

Integers arrive as a Number when they are safe and as a BigInt when not, and
floats as a Number.

## Development

```sh
npm ci
npm run lint
npm test
```

The integration test is skipped unless `MTSERVER_TEST_WS_URL` holds the
address of a server that runs the tic-tac-toe example as game 1. The encoding
tests read [testdata/vectors](../../testdata/vectors/README.md), as the Go
tests do.
