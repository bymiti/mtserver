# Known issues

Limits of gopherserver as it is built today.

- **Single node.** One core process serves every client. There is no
  clustering, no room placement across machines, and no failover; a
  machine crash or reboot drops its clients.
- **A crash loses live state.** Saved data survives, but a core crash ends
  its rooms and sessions: clients start new sessions instead of resuming.
- **WASM rooms end on a core update.** They live inside the core, so a core
  update closes them with reason `shutdown`. Rooms that must outlive core
  updates should run in a game process.
- **Rooms do not move between versions.** A running room stays on the game
  version it started on until it ends; there is no state migration yet.
- **Presence is not filled.** The store can map each online player to its
  session in Redis, but the core does not record players there yet.
- **No rate limits on clients.** Nothing limits how many connections a
  client opens, how many rooms it creates over time or how many requests
  it sends. What clients make the server hold is bounded: lobby events
  waiting for a room and room creations under way past the room buffer get
  `rate_limited` ([lobby.md](lobby.md)), as do one-way messages past what
  the next tick can carry ([real-time.md](real-time.md)). Messages waiting
  for a room, game or the server past the room buffer are not refused:
  the server stops reading that client's connection until there is room,
  for up to the gateway's write timeout (10 s), and then answers `internal`
  ([protocol.md](protocol.md#messages)). Put a proxy or firewall in front
  for public servers.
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
- **Go is the only SDK.** Games in other languages speak the
  [game contract](game-contract.md) directly, and there is no client SDK:
  a client speaks the [protocol](protocol.md) itself. The repository's
  only runnable client is the arena load test, `cmd/arenaload`; the
  tic-tac-toe example has none.
- **Large rooms fall back to TCP.** Unreliable state that does not fit one
  datagram, such as the arena's state for 200 players, goes over the
  client's connection instead of UDP ([real-time.md](real-time.md)).
- **The load test reads CPU time on Linux only.** `arenaload -pids` reads
  `/proc`, so elsewhere a run with `-pids` fails; leave it out there.
- **Admin tooling is minimal.** The only admin interface is the local admin
  HTTP API for game versions ([updates.md](updates.md#admin-api)), served on
  loopback only.
