# Updates

A game gets a new version, and the core a new build, while players stay in
their matches. [architecture.md](architecture.md#updates) gives the design;
this page covers how to run both.

## Updating a game

A game can run several versions at once. Each version is a game process
the core starts or attaches to, or a WASM module, as in
`MTSERVER_GAMES` ([game-contract.md](game-contract.md#running-games)).
The configured one is version 1.

1. Load the new version. The core starts or connects to it and waits for
   it to describe itself, declaring the game's name. A version that does
   not come up in time is dropped, and the running version stays.
2. New rooms, quick join's included, start on the new version. Quick join
   puts players only in rooms of the newest version.
3. Rooms on the old version play on until they end. The old version is
   then draining.
4. When the old version's last room ends, the core unloads it: it stops a
   process it started, and drops its connection to an attached one.

A version can also be unloaded at once, while it still has rooms: they
close with reason `shutdown`, telling the game first. The newest version
cannot be unloaded; load another to replace it.

A started version loaded through the admin API listens at
`game-<id>-<n>.sock` beside the store socket, where `<n>` is its version
number; the configured one listens at `game-<id>.sock`.

### Admin API

Versions are managed over HTTP. Set `MTSERVER_ADMIN_ADDR` to a
loopback address, such as `127.0.0.1:7310`, to serve the admin API there;
it needs `MTSERVER_ADMIN_TOKEN`, which each request carries as a bearer
token. Requests and answers are JSON.

| Request | Body | Answer |
|---|---|---|
| `GET /games` | | 200, `{games: [{id, name, versions}]}` |
| `POST /games/{id}/versions` | exactly one of `spawn` (the path of a program, which gets no arguments), `attach` (a socket path), `wasm` (a module path) | 201, the new version |
| `DELETE /games/{id}/versions/{n}` | | 204, once its rooms have closed and it has stopped |

A version is `{number, game_version, state_version, location, current,
draining, running, rooms}`: `location` is `process:<socket>` or
`wasm:<path>`, `current` marks the version new rooms start on, and `rooms`
lists its open rooms. Errors carry `{error}`: 401 without the token, 400
for a bad request, 404 for an unknown game or version, 409 for unloading
the current version or one that is still loading, or for loading one while
the core shuts down or hands over, and 422 when the new version does not
come up. A version still loading when a handover begins is not handed over:
it stops, and the load answers 409.

```sh
curl -H "Authorization: Bearer $MTSERVER_ADMIN_TOKEN" \
  -d '{"spawn": "/opt/games/tictactoe-1.1.0"}' \
  http://127.0.0.1:7310/games/1/versions
```

## Updating the core

Run the core under the supervisor, with a handover socket:

```sh
export MTSERVER_HANDOVER_SOCKET=/run/mtserver/handover.sock
mtserver supervise
```

The server's user must be able to write to the socket's directory. The
container image has `/run/mtserver` for this.

The supervisor runs the core, `MTSERVER_CORE_COMMAND` or its own
program by default, with the same environment. On SIGHUP it starts the
core command again, which takes over from the running core:

1. The new core connects to Postgres and Redis, then asks the running core
   to hand over on the handover socket.
2. The running core stops taking client messages: one already counted is
   handled, and the rest the client sends again after resuming.
3. Each room handles what its players already sent, then stops; the core
   records its players in order, settings, variables, timers with the time
   left, ticks and the messages waiting for the next tick. WASM rooms close
   with reason `shutdown`. Game processes are detached and keep running
   ([game-contract.md](game-contract.md#core-updates)). A game that hangs
   loses its rooms here ([below](#games-that-hang)).
4. The running core saves each session and sends each client a bye that
   asks it to resume.
5. It passes its listening sockets (TCP, WebSocket, UDP, the store socket,
   the admin API and the handover socket) to the new core over the handover
   socket, with the session IDs, the rooms, the user variables and the game
   versions with their process IDs.
6. The new core builds itself on them and checks that it can take the
   rooms over, then tells the running core it is ready. The running core
   answers and exits.
7. The new core takes the sessions back, so what the rooms send their
   players waits for them, reconnects to each game process, and takes its
   rooms back. It then serves on the same sockets. Connections made in
   between wait in the sockets' queues, so none is refused.
8. Each client resumes its session with its token and carries on in its
   rooms.

The supervisor marks the new core with `MTSERVER_TAKE_OVER=true`; a
core started that way by other means takes over the same way.

When the new core fails before the handover, the running core carries on
and its clients notice nothing. When it fails after the running core has
frozen, before it is ready, such as a core whose games do not match the
rooms it is handed, it never serves: the running core takes back the
sockets, sessions and rooms it handed over and serves on, and its clients
resume their sessions with it as they would with a new core. Once the update
is done, the old core has exited and the new one runs on. SIGINT and SIGTERM
pass to the cores, also in the middle of an update, and the supervisor exits
once they have stopped; it also exits when the core exits by itself.

Game processes started by an old core stay running after it exits. The
supervisor reaps them when they exit, so the core that adopted them sees
them go: it closes their rooms with `game_lost` and starts the game again,
as for any game process. A game version whose process is gone after the
handover loses its rooms the same way.

A core that crashes, rather than handing over, leaves the game processes
it started running, with their rooms lost. The core started next stops
each one still listening on the socket of a version it starts, or of a
version loaded through the admin API (`game-<id>-<n>.sock`), with SIGTERM
and then SIGKILL, and starts the configured versions afresh. It finds them
through their sockets, which needs Linux.

### Which builds can take over

A live update works only between two builds with the same handover format.
The new core asks in its own format before anything stops. A running core
that speaks another one refuses: it logs `refusing a handover in another
format`, serves on, and its clients notice nothing. The release notes say
when a release needs a full restart instead. Going from v0.1.0 to a later
release does.

For a full restart, stop the supervisor and start it again with the new
build. The rooms close with reason `shutdown`, and the games have 10 seconds
to answer that. Clients whose session is still within its resume window resume
it, though not their rooms. They get `room.closed` for each room, before the
bye or when they resume. The server waits 5 seconds for the rooms before it
disconnects the clients, so players of a game that hangs, or that needs
longer, may miss it. Their next request to the room gets `not_found`.

The new core brings the Postgres schema up to date before it takes over. Each
migration keeps the previous release working, so the running core serves on
meanwhile, and also when the new core fails. Back up the database before an
update all the same.

### Games that hang

A game process that does not answer cannot stop an update. The running core
gives all games together 15 seconds to finish what their players sent. A
room whose game leaves a request about it unanswered, for 10 seconds or until
that time is up, is lost: requests still waiting get the error `internal`,
and its players get `room.closed` with reason `game_lost`. When the process
does not take the detach either, the running core stops it, if it started it,
and the new core starts the game afresh. An attached game that hangs loses
its rooms too, but has to be restarted by hand.

Other games keep their rooms, as do the other rooms of a game that still
answers for them. They stand still until the update is done.

### Updating a container

Replacing a container, such as by pulling a new image, is a full restart: the
running core stops with its container, and there is nothing left to take over
from. For an update without one, run `mtserver supervise` in the container,
keep the container and give it the new binary: mount a directory for it, set
`MTSERVER_CORE_COMMAND` to the binary's path in it, replace the file by
renaming a new one over it, and send SIGHUP to the supervisor, which is
process 1 in the container:

```sh
mv ./core/mtserver.new ./core/mtserver
docker run --rm --user 65532:65532 --pid container:<container> busybox kill -HUP 1
```

`docker kill --signal=HUP` updates the core as well, but Docker then takes the
container as stopped by hand: its restart policy does not start it again after
a later crash. [self-hosting.md](self-hosting.md#update-in-place) has every
step.

The supervisor itself stays at the version the container started with. Games
that the server starts must be in the container too.
