# Known issues

Limits of mtserver as it is built today.

- **Single node.** One core process serves every client. There is no
  clustering, no room placement across machines, and no failover; a
  machine crash or reboot drops its clients.
- **A crash loses live state.** Saved data survives, but a core crash ends
  its rooms and sessions: clients start new sessions instead of resuming.
- **WASM rooms end on a core update.** They live inside the core, so a core
  update closes them with reason `shutdown`. Rooms that must outlive core
  updates should run in a game process.
- **A very full game loses its rooms on a core update.** One game version
  passes on at most about 65,000 rooms, because one message to the game
  process lists them all. `MTSERVER_MAX_ROOMS` keeps a server far below that
  unless it is raised or turned off.
- **Rooms do not move between versions.** A running room stays on the game
  version it started on until it ends; there is no state migration yet.
- **No player accounts.** The server has no login. A player is an anonymous
  session with a random ID, and a new session is a new player. A game that has
  to know who plays checks a signed token when the player joins
  ([game-contract.md](game-contract.md#identifying-players)).
- **Presence is not filled.** The store can map each online player to its
  session in Redis, but that means nothing before there are player accounts,
  so the core does not record players there.
- **No TLS.** The server does not encrypt client traffic. Without a proxy that
  ends TLS in front of it, resume tokens, the keys of UDP bindings, room
  passwords and `admin.login` tokens can be read on the way. Datagrams are
  authenticated, but never encrypted
  ([self-hosting.md](self-hosting.md#tls)).
- **Nothing is limited per IP address.** The server limits its connections,
  sessions and rooms, the rooms and pace of one client, the size of a
  message, and the memory it keeps for replays and for each WASM room
  ([getting-started.md](getting-started.md#limits)). But one machine may open
  every connection or session the server allows, or fill the rooms from many
  sessions, and lock others out. With enough sessions that acknowledge nothing,
  it can also fill the memory for replays, and the sessions that end to free it
  may include a player's. For a public server, limit connections per
  address in the firewall or a proxy in front
  ([self-hosting.md](self-hosting.md#limits-per-address)).
- **The UDP port is announced as it is.** Clients are told the port the server
  listens on, and send to the host they connected to. There is no setting to
  announce another port or host, and none to turn UDP off, so UDP must be
  published on the same port number. Clients that datagrams do not reach play
  on over their connection.
- **No metrics.** The server does not export its number of players, rooms or
  its load. `/healthz` says that it takes clients, and the admin API lists the
  games with their open rooms.
- **A hung game process is not detected.** The server starts a game again when
  its process exits or drops the connection. A process that hangs but stays
  connected still counts as running, while creating a room fails after 10
  seconds. Kill the process, and the server starts it again; or load another
  version and unload the old one
  ([updates.md](updates.md#admin-api)). A WASM room that hangs is stopped after
  10 seconds.
- **A hung or slow game delays a full restart.** A stop with a hung game takes
  about 15 seconds. The clients are disconnected after 5 seconds all the same,
  so players of a game that hangs, or that needs longer to close its rooms, may
  not get `room.closed`. Their next request to the room gets `not_found`.
- **A game's own background work can lose calls during a core update.** What a
  game sends about a room from outside its event handlers, while a new core
  takes over, may not arrive. That lasts up to 15 seconds when another room of
  the same game hangs ([game-contract.md](game-contract.md#core-updates)).
- **The store has no atomic read and write.** Each call stands alone. When two
  rooms read a value, change it and write it back, one change is lost
  ([writing-a-game.md](writing-a-game.md#saving-data)). And a game that sends
  `match.put` again because it got no answer may record the match twice.
- **The Go SDK has no calls for player records.** The store API has
  `player.put`, `player.get` and `match.get`, but the SDK offers only `Get`,
  `Put`, `Delete` and `RecordMatch`. Keep player data under the game's own
  keys, named by an account the game has verified.
- **No arguments for games.** The server starts a game process without
  arguments, so its settings go through the environment, and a game that needs
  an interpreter needs a wrapper script or program.
- **Game processes left by a crash are found on Linux only.** A core
  started after a crash stops the game processes the crashed core left
  running by finding them through their sockets, which needs Linux.
  Elsewhere such a process keeps its socket, and the game does not come
  back until it is stopped by hand.
- **A core that fails while taking back a handover stops.** When a new
  core fails before it is ready, the running core rebuilds itself on what
  it handed over. Should that rebuild fail, such as when its listening
  sockets cannot be remade, no core serves until one is started again, as
  after a crash.
- **Few SDKs.** Go is the only SDK for games; games in other languages speak
  the [game contract](game-contract.md) directly. The only client SDK is the
  [JavaScript client](../sdk/js/README.md), which is not on npm yet; other
  clients speak the [protocol](protocol.md) themselves.
- **Large rooms fall back to TCP.** Unreliable state that does not fit one
  datagram, such as the arena's state for 200 players, goes over the
  client's connection instead of UDP ([real-time.md](real-time.md)).
- **The load test reads CPU time on Linux only.** `arenaload -pids` reads
  `/proc`, so elsewhere a run with `-pids` fails; leave it out there.
- **Admin tooling is minimal.** The only admin interface is the local admin
  HTTP API for game versions ([updates.md](updates.md#admin-api)), served on
  loopback only.
