# Protocol

mtserver's own client protocol, version 1. It has three layers:

1. **Frames** split a byte stream into messages.
2. **Values** encode typed data: null, booleans, integers, floats, strings,
   bytes, arrays and maps, nested.
3. **Messages** wrap a value in an envelope that says what it is, who it is
   for and what it answers.

Frames and values are the shared binary encoding, also used by the game
contract, and live in the public Go package `pkg/wire`. The envelope, the
handshake, session resume and errors live in `internal/protocol`.

All integers in fixed-size fields are big-endian. A **varint** is an unsigned
LEB128 integer of at most 10 bytes holding a 64-bit value; it must use the
fewest bytes possible, so `80 00` for zero is invalid.

## Canonical encoding

Every value and message has exactly one valid encoding. A decoder rejects
anything else, and a valid input re-encodes to the same bytes. That means:

- varints are minimal;
- map keys are sorted in ascending byte order, with no duplicates;
- strings, map keys and message names are valid UTF-8;
- a frame, message or value has no trailing bytes;
- undefined tags, kinds, target types and frame flag bits are errors.

Compressed frames are the one exception: the same payload can compress to
different bytes. The canonical rule applies to the payload after
decompression.

## Frames

```
+----------------+---------+-------------------+
| length: uint32 | flags:1 | payload: length B |
+----------------+---------+-------------------+
```

- `length` is the number of payload bytes that follow the 5-byte header.
- `flags`:

  | Bit | Name | Meaning |
  |---|---|---|
  | `0x01` | deflate | The payload is compressed with raw DEFLATE (RFC 1951). |
  | other | reserved | Must be 0. A frame with any other bit set is invalid. |

- The payload is one message.

### Size limits

| Limit | Bytes | Meaning |
|---|---|---|
| first message | 8 KiB (8 192) | The largest hello or resume a server accepts |
| default | 1 MiB (1 048 576) | Used for everything else until the handshake settles a limit |
| minimum | 4 KiB (4 096) | Every peer accepts frames at least this large |
| maximum | 16 MiB (16 777 216) | No peer may announce a larger limit |

Each side announces the largest frame it accepts in the handshake
(`max_frame`), and the other side never sends a larger one. The limit counts
payload bytes, both on the wire and, for a compressed frame, after
decompression. A receiver checks `length` against its limit before it reads or
allocates the payload, grows its buffer only as payload bytes arrive, and stops
inflating a compressed payload once it passes the limit.

A sender compresses only when that makes the payload smaller. A compressed
payload must be one complete DEFLATE stream with nothing after it. Servers of
version 1 send uncompressed frames only, so a client need not be able to
inflate.

### Transports

| Transport | Framing |
|---|---|
| TCP, Unix socket | Frames follow each other on the stream. |
| WebSocket | Each binary WebSocket message holds exactly one frame, header included. Text messages are invalid. |

A receiver of a frame that is too large sends the error `frame_too_large`.
Over WebSocket the server cannot: it closes with status 1009 instead, as
[Connecting over WebSocket](#connecting-over-websocket) explains.

The header is kept on message-based transports so every transport uses the
same flags and limits.

A session runs only over transports that deliver every frame, once and in
order. Message IDs, acknowledgements and replay rely on that: acknowledging
the highest `id` received acknowledges every lower one. UDP carries no
session of its own; it carries [datagrams](#datagrams) beside a session's
connection.

### Connecting over WebSocket

- **Path.** Every path on the WebSocket port is the endpoint, so
  `ws://<host>:<port>/` will do. A plain `GET /healthz`, without an upgrade,
  is a health check: it answers 200 while the server takes clients and 503
  while it shuts down or hands over to its successor.
- **Subprotocol.** There is none. A client that offers one gets no
  subprotocol back, which browsers and some libraries treat as a failure.
- **Origin.** A browser names the origin of the page that connects. The
  server refuses the upgrade with status 403 unless the origin's host and
  port are the ones the request was sent to, or match a pattern in
  `MTSERVER_WS_ORIGINS`. The port is part of the match, so a page from a local
  development server needs `localhost:*`, and `localhost` alone does not
  match `localhost:5173`; `127.0.0.1` is a different host again. The server
  logs a warning with a refused origin. Clients that are not browsers
  usually send no origin and are not checked.
- **TLS.** The server speaks plain `ws://`. A page served over `https://` can
  only open `wss://`, so put a reverse proxy that ends TLS in front of the
  server. It must pass the `Host` header on, or the page's origin has to be
  listed.
- **A full server** answers the upgrade with status 503. Over TCP it closes
  the connection at once.
- **How connections close.** The server says why in its last message, a bye or
  an error with `id` 0, and then drops the connection without a WebSocket
  closing handshake. A client therefore sees close code 1006, whatever the
  reason, and goes by that last message, or resumes when there was none.
- **Close code 1009** is the one exception. It means `frame_too_large`: the
  client sent a message over the server's `max_frame`, and gets no error
  message. The server did not count that message. A client that resumes must
  not send it again, or the connection closes the same way each time; as
  message IDs may not skip a number, another message has to take its `id`, or
  the client starts a new session. It is better to check the size before
  sending.

### Example

A frame holding the string value `"hi"` (`07 02 68 69`):

```
00 00 00 04   length 4
00            no flags
07 02 68 69   payload
```

## Datagrams

Beside its connection, a session can send and receive one-way messages
over UDP, for real-time traffic where the newest message matters more than
every message. Datagrams may be lost, duplicated or reordered on the way;
the session itself, with its numbering and replay, stays on the
connection.

### Binding

The client sends the request `udp.bind`, with no target and a null body,
on its connection. The reply's body is a map:

| Key | Type | Meaning |
|---|---|---|
| `binding` | uint | Binding ID, ≥ 1, carried in every datagram |
| `key` | bytes | 32-byte key that authenticates the binding's datagrams |
| `port` | uint | The port the server listens on for datagrams |

- The client sends its datagrams to `port` on the host it connected to. The
  server does not know of a port mapping in front of it, so a container or a
  NAT must publish UDP on the same port number. When datagrams reach the
  server through another host than the connection does, the client has to
  take that host from its own configuration.
- A server without UDP answers `not_found`.
- A new `udp.bind` replaces the session's binding; datagrams of the old one
  are dropped.
- A binding ends with its session and lives only on the server that made
  it. A client binds again after every resume.

### Format

```
+--------------+-----------------+---------+----------+
| direction: 1 | binding: uint64 | message | tag: 16  |
+--------------+-----------------+---------+----------+
```

- `direction` is `01` from client to server and `02` from server to
  client.
- `binding` is the binding ID.
- `message` is one message as in [Messages](#messages), with no frame
  header. It must be a one-way message (kind 7), and its `id` is the
  datagram's sequence number.
- `tag` is the first 16 bytes of HMAC-SHA256, keyed with the binding's key,
  over everything before it.
- A datagram is at most **1200 bytes**, header and tag included, so that it
  fits a typical path MTU without fragmentation.
- Datagrams are authenticated, not encrypted: nobody without the key can
  forge or change one unnoticed, but anybody on the path can read it.

### Sequence numbers

Each side numbers the datagrams it sends on a binding from 1, apart from
the session's message IDs. Datagrams are never acknowledged or replayed. A
receiver takes each sequence number once: a number above the highest it
has taken, or one up to 63 below it that it has not taken yet. It drops
older numbers and numbers it has taken.

### Address

The key proves which session a datagram belongs to, but not that the client
receives at the address the datagram names as its source. So the server
sends a binding's datagrams only to an address the client has **confirmed**.
These datagrams set the address up. They have no target:

| Name | From | Body |
|---|---|---|
| `udp.ping` | client | any |
| `udp.pong` | server | the body of the ping it answers |
| `udp.challenge` | server | 8 random bytes |
| `udp.confirm` | client | the body of the challenge it answers |

1. After binding, the client sends `udp.ping`.
2. The server takes a datagram from an address that is not the confirmed one
   and sends `udp.challenge` there. A challenge has about 60 bytes. The
   server sends a session at most one every 250 ms, also when it binds
   again, and repeats the same value while the address stays the same.
3. The client answers every `udp.challenge` with `udp.confirm`, from the
   socket the challenge arrived on. When the value is right and comes from
   the address it was sent to, that address becomes the confirmed one. The
   server drops any other `udp.confirm` without an answer.
4. The client sends `udp.ping` again, right after the confirmation. The
   server answers a ping with `udp.pong` only when it comes from the
   confirmed address, so a pong shows that datagrams get through both ways
   and that the server sends the session's datagrams there.

Any of these can get lost, so a client repeats `udp.ping`, for example every
200 ms, until it gets a pong.

- **Before the first confirmation,** messages to the client go over the
  connection. The server already takes the client's one-way messages from
  datagrams.
- **When the address changes,** as when a NAT gives the client a new port,
  the next datagram from the new address brings a challenge there. Until the
  client confirms it, the server keeps sending to the old address. Only the
  latest new address can be confirmed; each one gets a new value.
- **A client that ignores challenges** gets everything over its connection.
- **When no pong comes** within a few seconds, UDP does not work between the
  client and the server, for example because a firewall blocks it. The
  client carries on over its connection, which needs nothing from it, and
  may try again after its network changes.
- **When pongs stop coming** on an address that was confirmed, the server
  does not notice and still sends there. A client that wants to notice pings
  now and then, and sends `udp.bind` again when no pong comes: the new
  binding has no confirmed address, so its messages go over the connection.

### Delivery

- **Dropped without an answer:** a datagram for an unknown binding, in the
  wrong direction, with a bad tag, with a sequence number already taken or
  too old, over 1200 bytes, or carrying anything but a one-way message.
- **Client to server.** A datagram's message reaches its target as a one-way
  message sent on the connection would, except that it is not numbered with
  the session's messages, and a target too busy to take it drops it rather
  than wait. A failure such as an unknown target comes back as an
  unsolicited error on the connection, as it would for a one-way message
  sent there.
- **Server to client.** Rooms may send messages unreliably
  ([game-contract.md](game-contract.md#host-calls)). Such a message goes in
  a datagram when the session has a binding with a confirmed address and
  the message fits; otherwise it goes on the connection like any other.
  A session too busy to take it drops it, and so does one whose client is
  away or far behind ([real-time.md](real-time.md#udp)).
- **Rate.** Datagrams count against an allowance of their own, as large as
  the connection's ([Limits on a client](#limits-on-a-client)). Those past it
  are dropped.

## Values

A value starts with a one-byte tag:

| Tag | Type | Then |
|---|---|---|
| `00` | null | nothing |
| `01` | false | nothing |
| `02` | true | nothing |
| `03` | int | varint of the zigzag-encoded signed 64-bit integer |
| `04` | uint | varint of the unsigned 64-bit integer |
| `05` | float32 | 4 bytes, IEEE 754 binary32 |
| `06` | float64 | 8 bytes, IEEE 754 binary64 |
| `07` | string | varint byte length, then that many bytes of UTF-8 |
| `08` | bytes | varint byte length, then that many bytes |
| `09` | array | varint count, then that many values |
| `0a` | map | varint count, then that many entries: a key (varint byte length and UTF-8, no tag) followed by a value |

- **Zigzag** maps a signed integer `n` to `(n << 1) ^ (n >> 63)`, so 0, -1, 1,
  -2 become 0, 1, 2, 3.
- **int and uint are different types.** `03 02` (int 1) and `04 01` (uint 1)
  are both valid and decode to different types.
- **Floats** keep their exact bits, NaN payloads and negative zero included.
- **Map keys** are strings, sorted in ascending byte order, unique.
- **Nesting:** arrays and maps nest at most 64 deep; the top-level container
  is depth 1.
- **Value limit:** one encoded value holds at most 65 536 values, itself and
  every nested value included. Each array element and each map entry counts
  as one value; map keys do not count. Encoders refuse a larger value and
  decoders reject it, so the memory one decoded value takes has a fixed bound
  beyond its own bytes, whatever the frame size.
- **Counts and lengths** never exceed the bytes left in the input; every array
  element and map entry takes at least one byte. A decoder charges each count
  against the value limit as soon as it reads it, before it reserves memory:
  a count past the limit fails at once, and the room reserved for counts
  within it, forged or not, stays within the same fixed bound.

### Examples

| Value | Encoding |
|---|---|
| null | `00` |
| true | `02` |
| int 0 | `03 00` |
| int -1 | `03 01` |
| int 1 | `03 02` |
| int 300 | `03 d8 04` |
| uint 300 | `04 ac 02` |
| float32 1.5 | `05 3f c0 00 00` |
| float64 1.5 | `06 3f f8 00 00 00 00 00 00` |
| `"hi"` | `07 02 68 69` |
| bytes `ca fe` | `08 02 ca fe` |
| `[true, null]` | `09 02 02 00` |
| `{"a": int 1, "b": [true, null]}` | `0a 02 01 61 03 02 01 62 09 02 02 00` |

## Messages

A frame payload is one message:

```
kind:1 | id:varint | reply_to:varint | target_type:1 | [target_id:varint] | name_len:varint | name | body:value
```

| Field | Meaning |
|---|---|
| `kind` | What the message is; see the table below. |
| `id` | Session sequence number; see [Message IDs](#message-ids). |
| `reply_to` | The `id` of the request a reply or error answers, else 0. |
| `target_type` | `0` none (the server itself), `1` room, `2` game. |
| `target_id` | The room or game ID, ≥ 1. Present only when `target_type` is not 0. |
| `name` | What a request or message is about, such as `join` or `move`; at most 255 bytes of UTF-8. |
| `body` | Exactly one value, filling the rest of the payload. Null when there is nothing to send. |

For a message from a client, the target is the destination. For a message to
a client, it is the room, game or server the message comes from. The
requests a game, a room and the server itself answer are in
[game-contract.md](game-contract.md) and [lobby.md](lobby.md). Rooms and games are
always addressed by ID. Room and game IDs start at 1; 0 names no room or game.

### Kinds

| Kind | Name | Sent by | Fields allowed |
|---|---|---|---|
| 1 | hello | client | body only |
| 2 | welcome | server | body only |
| 3 | resume | client | body only |
| 4 | resumed | server | body only |
| 5 | request | either | `id` ≥ 1, `name` not empty, target; `reply_to` 0 |
| 6 | reply | either | `id` ≥ 1, `reply_to` ≥ 1, target; `name` empty |
| 7 | message | either | `id` ≥ 1, `name` not empty, target; `reply_to` 0 |
| 8 | error | either | `id` (≥ 1 when `reply_to` is set), `reply_to`, target; `name` empty |
| 9 | ping | either | body only |
| 10 | pong | either | body only |
| 11 | bye | either | body only |

Kinds 1 to 4 and 9 to 11 are **control** messages: `id`, `reply_to`, target
and `name` are all zero or empty. Kinds 5 to 8 are **session** messages.

- A **request** expects exactly one reply or error with `reply_to` set to its
  `id`.
- A **message** is one-way and gets no answer.
- An **error** answers a request when `reply_to` is set; it is then a session
  message and has an `id`.
- Messages from a room may arrive before the reply to the request that
  created or joined it, so a client must be ready for them from the moment it
  sends that request.
- An error with an `id` and `reply_to` 0 is an **unsolicited session error**:
  it reports a failure that answers no request, such as a room failing to
  handle a one-way message. It is numbered, acknowledged and replayed on
  resume like any session message.
- A request or one-way message whose room, game or server already has the
  core's room buffer (256) of client messages waiting is not refused at
  once: the server reads nothing more from the connection until it can
  pass the message on. When it still cannot after 1 second, the message is
  dropped and the client gets `rate_limited`, answering the request, or as an
  unsolicited error for a one-way message. The message counts as received.
  A datagram's message is dropped instead ([Delivery](#delivery)).
- A session message larger than the client's `max_frame` is not sent. The
  client gets an `internal` error with `details` set to `{"size": its size}`
  in its place, answering the request when the message was a reply.
- An error with `id` 0 belongs to the connection, not the session, and is not
  replayed on resume; handshake failures are sent this way.

### Message IDs

Each side numbers the session messages it sends: the first is 1, and each
next one is one higher. Numbering continues across resumes for the life of the
session. Control messages always have `id` 0. The receiver tracks the highest
`id` it has received; this is its **last received** value, used to
acknowledge messages in heartbeats and on resume.

### Example

A request to room 42 named `join` with body `{"seat": uint 2}`:

```
05                 kind: request
01                 id 1
00                 reply_to 0
01 2a              target: room 42
04 6a 6f 69 6e     name "join"
0a 01 04 73 65 61 74 04 02   body {"seat": uint 2}
```

A reply with `id` 7 to request 1, with no body: `06 07 01 00 00 00`.

## Bodies

Control messages and errors carry a map body with the keys below. Receivers
ignore keys they do not know, so later versions can add keys. A missing
required key, or a key with the wrong type, makes the message invalid.

### Handshake

The first message on a new connection is the client's **hello** or
**resume**. The server answers with **welcome**, **resumed** or an error, and
only then may session messages flow. The first message is at most 8 KiB, even
though the server's `max_frame` is usually larger, and the answer at most the
default frame limit. A server that already holds as many sessions as it may
answers a hello with `rate_limited` and `id` 0 and closes the connection; the
client can try again later. A resume is not refused for this reason.

**hello** (client)

| Key | Type | Required | Meaning |
|---|---|---|---|
| `versions` | array of uint | yes | Protocol versions the client speaks, 1 to 16 entries, each ≥ 1 |
| `max_frame` | uint | yes | Largest frame the client accepts, 4 KiB to 16 MiB |
| `client` | string | no | Client name and version, at most 255 bytes |

**welcome** (server)

| Key | Type | Required | Meaning |
|---|---|---|---|
| `version` | uint | yes | The negotiated version, ≥ 1 |
| `session` | string | yes | Session ID, 1 to 64 bytes |
| `token` | bytes | yes | Resume token, 16 to 64 bytes |
| `max_frame` | uint | yes | Largest frame the server accepts, 4 KiB to 16 MiB |
| `heartbeat_ms` | uint | yes | Longest gap between client pings, in milliseconds, ≥ 1 |
| `resume_window_ms` | uint | yes | How long the server keeps a dropped session, in milliseconds |

Example hello offering version 1 with a 64 KiB frame limit:

```
01 00 00 00 00                          kind hello, no id, reply_to, target or name
0a 02                                   map, 2 entries
  09 6d 61 78 5f 66 72 61 6d 65         "max_frame"
  04 80 80 04                           uint 65536
  08 76 65 72 73 69 6f 6e 73            "versions"
  09 01 04 01                           [uint 1]
```

### Version negotiation

The server picks the highest version that is both in the client's `versions`
and among its own. If there is none, it sends an error with code
`unsupported_version`, `id` 0, and `details` set to
`{"versions": [the server's versions]}`, then closes the connection.

This document describes version 1.

### Session resume

A session outlives its connection. When a connection drops, the server keeps
the session for `resume_window_ms`. A client that reconnects within that time
sends **resume** instead of hello:

**resume** (client)

| Key | Type | Required | Meaning |
|---|---|---|---|
| `versions` | array of uint | yes | As in hello |
| `max_frame` | uint | yes | As in hello |
| `session` | string | yes | The session to resume |
| `token` | bytes | yes | The latest token the server gave for this session |
| `last_received` | uint | yes | The client's last received session message `id` |

**resumed** (server) has every welcome key plus:

| Key | Type | Required | Meaning |
|---|---|---|---|
| `last_received` | uint | yes | The server's last received session message `id` |

Rules:

- **Tokens are single use.** Every welcome and resumed carries a new token. The
  token a resume used keeps working until the client sends its first message
  on the resumed connection, so a client that loses the connection before the
  resumed reply arrives can resume again with it. After that only the new
  token works, so the client sends nothing on a resumed connection until it
  has read **resumed**. A token is opaque to the client.
- **Replay.** Each side keeps the session messages it sent until the peer
  acknowledges them. After a resume, each side resends, in order, every
  session message with an `id` greater than the peer's `last_received`, then
  carries on numbering where it left off.
- **Rejection.** If the session is unknown or expired, the token is wrong, or
  the server no longer holds every message the client has not acknowledged, the
  server sends an error with code `resume_rejected` and `id` 0 and closes the
  connection. The client then starts a new session with hello. An unknown
  session and a wrong token get the same answer.
- **Frame limit.** If a message the server has to replay is larger than the
  resume's `max_frame`, the server sends `resume_rejected` with `details` set
  to `{"max_frame": the size needed}`. The session and token stay as they
  were, so the client can resume again with a larger `max_frame`.
- The version is negotiated again on resume, as in hello.

### Heartbeats

**ping** and **pong** bodies carry one key:

| Key | Type | Required | Meaning |
|---|---|---|---|
| `last_received` | uint | yes | The sender's last received session message `id` |

The client sends a ping at least every `heartbeat_ms`; either side may ping at
any time, and the receiver must answer with a pong. The server pings when a
client leaves much unacknowledged, and a client that does not answer risks its
session ([Limits on a client](#limits-on-a-client)). A receiver whose pongs are
still waiting to be written may answer several pings with one pong, carrying
the latest `last_received`. Each heartbeat acknowledges
session messages, so the peer can drop them from its replay buffer. A side
that hears nothing from its peer for several heartbeat intervals treats the
connection as dropped; the session stays resumable for `resume_window_ms`.

### Limits on a client

The numbers here are the server's defaults. The operator can change most of
them ([getting-started.md](getting-started.md#limits)).

- **Unacknowledged messages.** The server keeps every session message until
  the client acknowledges it, up to 4096 messages and 4 MiB of payload. A
  session that goes past either limit ends: a connected client gets a bye with
  reason `overflow`, and one that is away gets `resume_rejected` when it
  resumes. The server also ends sessions, those that hold the most first, when
  all sessions together hold over 512 MiB.
- **Server pings.** Once 128 messages or 32 KiB are unacknowledged, the server
  sends a ping, and no other until the client has sent a ping or pong. A client
  that reads what it gets, answers pings and keeps to the pace below stays far
  from the limits. It may also ping early on its own.
- **Dropped messages.** A client that falls behind loses some one-way
  messages for good. Messages that other clients caused (`user.message`,
  `room.message`, `room.vars.changed` and `user.vars.changed`) are dropped
  while the session holds more than half of either limit, or when one does not
  fit in what is left. Messages that a room
  sends unreliably are dropped as [real-time.md](real-time.md#udp) says.
  Dropped messages take no `id`, so the client sees no gap.
- **Pace.** A connection may carry 100 frames a second from the client, with
  bursts of 200, and 256 KiB a second, with bursts of 1 MiB. Every frame after
  the handshake counts, pings included, by its payload size before or after
  decompression, whichever is larger. WebSocket's own ping and pong frames
  count as well. Past that, the server reads the connection more slowly, so
  all messages, pings included, arrive later.
- **Refused messages.** A client that stays over the pace also delays its own
  acknowledgements, which wait behind its messages. Once it has been over the
  pace for a second, and messages to it are being dropped or it leaves 2048
  messages or 3.5 MiB unacknowledged, the server stops waiting and refuses the
  messages that are over the pace, until an acknowledgement arrives. A short
  burst over the pace only waits. A refused request gets
  `rate_limited`. For refused one-way messages the client gets one
  unsolicited `rate_limited` error a second at most. All of them count as
  received. A client that sends inputs often, such as with every frame it
  draws, should combine them to stay below 100 messages a second.

### Bye

**bye** ends the connection on purpose.

| Key | Type | Required | Meaning |
|---|---|---|---|
| `reason` | string | no | Short machine-readable reason, at most 255 bytes |
| `resume` | bool | no | When true, the client should reconnect and resume, as during a server update or restart. When false or missing, the session has ended and its token no longer works. |

The server sends these reasons, and a client must accept others:

| Reason | `resume` | Meaning |
|---|---|---|
| `shutdown` | true | The server is stopping, or another takes over from it |
| `overflow` | false | Too much was left unacknowledged ([Limits on a client](#limits-on-a-client)) |

### Errors

**error** body:

| Key | Type | Required | Meaning |
|---|---|---|---|
| `code` | string | yes | Machine-readable code, at most 255 bytes |
| `message` | string | no | Human-readable explanation, at most 1024 bytes |
| `details` | any | no | Extra data, depending on the code |

| Code | Ends the connection | Meaning |
|---|---|---|
| `bad_frame` | yes | A frame or message could not be decoded |
| `frame_too_large` | yes | A frame was larger than the receiver's limit |
| `protocol_violation` | yes | A valid message arrived when it is not allowed, such as a request before the handshake |
| `unsupported_version` | yes | No common protocol version |
| `resume_rejected` | yes | The session cannot be resumed; start a new one |
| `not_found` | no | Unknown target or name |
| `forbidden` | no | Not allowed for this session |
| `rate_limited` | only with `id` 0 | Too many messages, a busy room or a full server; try again later. With `id` 0 it ends a handshake |
| `bad_request` | no | The request body is wrong |
| `internal` | no | The server failed |

Clients treat an unknown code as a non-fatal error unless the server closes
the connection. A side that sends a fatal error closes the connection after
sending it.
