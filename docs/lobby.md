# Lobby

The lobby is what the core does for clients on its own, without asking a
game: room settings, room and user variables, messaging and matchmaking.
It uses the messages of the client protocol ([protocol.md](protocol.md));
[game-contract.md](game-contract.md) covers creating, joining and leaving
rooms, which the lobby adds settings to.

Requests go to one of three targets:

- **a game**, to list its rooms or find one to join;
- **a room**, for what happens inside it;
- **none**, the server itself, for what belongs to the client's session.

Every request or message to a room whose name starts with `room.` is the
core's and never reaches the game; an unknown one gets `not_found`. Players
are named by their session ID.

## Rooms

### Settings

A `room.create` body that is a map may carry the room's settings under the
key `room`. The game gets the rest of the map as the room's options, so it
never sees the settings, the password included. The creator joins the room
with those options as its join body ([game-contract.md](game-contract.md#events)).

| Key | Type | Meaning |
|---|---|---|
| `capacity` | uint ≥ 1 | Most players at once. Missing means no limit |
| `password` | string, at most 255 bytes | Needed to join. Missing or empty means none |
| `vars` | map | The room's first variables ([Variables](#variables)) |

A bad setting gets `bad_request`, and a room past a limit `rate_limited`
([Limits on rooms](#limits-on-rooms)).

- **Join.** `room.join` takes `{password}` for a room with one. A wrong
  password gets `forbidden` with `details` `{"reason": "password"}`, a full
  room `forbidden` with `{"reason": "full"}`, both before the game hears of
  the player. The creator needs no password. Anything else in the body, or a
  body that is not a map, goes to the game as the player's join body, without
  the key `password`, which is reserved for the core.
- **Owner.** The player in the room longest is its owner: the creator,
  who always joins first, then, when the owner leaves, the player who
  joined next.
- **Empty rooms close** when their last player leaves, with reason `empty`.

### Limits on rooms

Creating a room, with `room.create` or a quick join that finds none, gets
`rate_limited` past one of these limits. The `details` name the limit:

| `details` | When | Default |
|---|---|---|
| `{"reason": "max_rooms_per_session"}` | The client is already in this many rooms, whether it created or joined them | 8 |
| `{"reason": "max_rooms"}` | The server has this many rooms open, over all its games | 10000 |
| `{"reason": "max_rooms"}` | The game runs as a WASM module, and this many rooms of WASM games are open | 256 |

- Rooms still being created count too, so requests sent at once cannot pass a
  limit.
- Joining a room is not limited.
- A client may create a room again once it has left one, or once other
  rooms have closed. A room closes shortly after its last player leaves.
- Rooms that carry over a core update count, but none is refused.

The operator sets the limits, or turns them off, as
[getting-started.md](getting-started.md#limits) says.

### Room requests

Only players in the room may send these; others get `forbidden`.

| Name | Body | Reply | |
|---|---|---|---|
| `room.info` | null | the room's [summary](#room-list), `game` (uint) and `members`: array of `{player, vars}` in the order they joined, with each player's user variables. In very large rooms, also `vars_omitted` ([below](#players-of-a-large-room)) | |
| `room.message` | any, at most 8192 bytes encoded | null | Every player in the room, the sender included, gets the message `room.message` from the room with `{player, body}` |
| `room.vars.set` | `vars` | null | Owner only. See [Variables](#variables) |
| `room.settings` | optional `capacity` (uint), optional `password` | null | Owner only. Capacity 0 removes the limit and an empty password removes the password. A capacity below the players in the room lets no one in until enough have left |

`room.message`, `room.vars.set` and `room.settings` may also be sent as
one-way messages; a failure then comes back as an unsolicited error.

#### Players of a large room

A `room.info` reply always lists every player, but it carries at most
512 KiB and 32768 values of user variables, which is 256 full sets. Past
that, the players who joined last come as `{player}`, without the key `vars`,
and the reply has `vars_omitted`, which is true. The key is missing when no
variables were left out. A client still gets each change those players make
later, as `user.vars.changed`. The reply also grows by about 40 bytes for each
player, so a client that announces a small `max_frame` can still be too small
for it, and gets `internal`.

### Room list

`room.list`, sent to a game, lists its rooms in ascending ID order.

| Key | Type | Meaning |
|---|---|---|
| `filters` | map, optional | Only rooms whose variables match ([Filters](#filters)) |
| `after` | uint, optional | Only rooms with a higher ID, to read the next page |
| `limit` | uint, 1 to 100, optional | Most rooms to return; 50 when missing |

The reply is `{rooms}`, each room a summary:

| Key | Type | Meaning |
|---|---|---|
| `room` | uint | The room's ID |
| `players` | uint | Players in it |
| `capacity` | uint | Most players; 0 means no limit |
| `locked` | bool | Whether it has a password |
| `owner` | string | Its owner |
| `vars` | map | Its variables |

## Variables

Rooms and client sessions carry variables: a map from names to any value of
the encoding. A change is a map too: each value replaces a variable, and
null deletes one.

| Limit | |
|---|---|
| Variables in one set | 32 |
| Name | 1 to 64 bytes |
| Encoded size of a set, and of a change | 2048 bytes |
| Nesting of a set, and of a change | 8 levels, the set itself being the first |
| Values in a set, and in a change | 128, counting the set itself and every nested value, but not the keys of maps |

A change past a limit, or that is not a map, gets `bad_request` and changes
nothing.

- **Room variables** are set by the owner with `room.vars.set`, by the game
  with the host call of the same name, or at creation. Every player in the
  room gets the message `room.vars.changed` from the room with `{vars}`, the
  change, and `player`, the owner who made it, missing when the game did.
- **User variables** belong to a client session. It sets them with
  `user.vars.set` to the server, with `{vars}`. The other players of each room
  the session is in get the message `user.vars.changed` from that room with
  `{player, vars}`. While one of those rooms has more lobby events waiting
  than the core's room buffer (256), the change gets `rate_limited` and
  changes nothing. They end with the session. An update hands them over to the
  next core; a session resumed after a core crash starts with none.

## Matchmaking

`room.quick_join`, sent to a game, joins the client to one of its open
rooms: one with no password and a free place that the client is not in yet,
whose variables match `filters`. Of those, it picks the room with the most
players, the lowest ID first among equals, so rooms fill before new ones
start.

| Key | Type | Meaning |
|---|---|---|
| `filters` | map, optional | Variables the room must hold ([Filters](#filters)) |
| `create` | a `room.create` body, optional | When no room fits, create one from it, with the filters' values among its variables so it matches them |
| `join` | any, optional | The player's join body, which the game gets when it lets the player in, whether the room was open or is created. Null when missing |

The reply is `{room, joined}`, as for `room.create`. A room that fills or
closes before the client gets in, or whose game refuses the player with
`forbidden`, is passed over for the next one. With no room left and no
`create`, the client gets `not_found`. A room that matches but has more
lobby events waiting than the core's room buffer (256) answers
`rate_limited`.

A game runs at most 256 room creations at once, for `room.create` and
quick join alike; past that, the request gets `rate_limited` without
`details`. The [limits on open rooms](#limits-on-rooms) apply as well.

### Filters

A filter map names variables and the values they must hold. A null value
means the variable must not be set. The limits on a set of
[variables](#variables), 32 names and 2048 bytes among them, hold for a filter
map too; one past them gets `bad_request`.

Values match when they have the same type and are equal, with one exception:
an int and a uint of the same value match, at the top and inside arrays and
maps. An integer never matches a float, not even 3 and 3.0, and some
languages, JavaScript among them, turn a whole float into an integer when they
send it back. So use integers, strings and booleans for the variables that
filters look at.

## Messages

| Name | Target | Body | Reply |
|---|---|---|---|
| `user.message` | the server | `to` (a player), `body`: any, at most 8192 bytes encoded | null; `not_found` when `to` has no live session |
| `admin.login` | the server | `token` | null; `forbidden` for a wrong token |
| `admin.broadcast` | the server | `body` | `sent` (uint): how many sessions it reached; `forbidden` unless the session is an admin |

- **Private messages.** `to` gets the message `user.message` from the
  server with `{player, body}`, `player` being the sender. It may be sent as
  a one-way message too.
- **Limits.** A `user.message` or `room.message` whose body is over 8192
  bytes encoded, or nests too deeply to relay, gets `bad_request` and reaches
  no one.
- **Best effort.** The messages one client causes for others, `user.message`,
  `room.message`, `room.vars.changed` and `user.vars.changed`, are dropped
  for a client that is far behind in reading or acknowledging what the server
  sent it. The null reply to a sender says that the server took the message,
  not that it was delivered. A client that resumed after a long gap reads
  `room.info` again to learn the current variables.
- **Admin broadcasts.** A session becomes an admin by logging in with the
  token in `MTSERVER_ADMIN_TOKEN`, at least 16 bytes long, and stays one
  until it ends; an update hands that over to the next core, but a session
  resumed after a core crash logs in again. With no token set, no session
  can. Every live session then gets the message `admin.message` from the
  server, with the broadcast's `body` as its body.
