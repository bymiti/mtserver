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
- **Rooms do not move between versions.** A running room stays on the game
  version it started on until it ends; there is no state migration yet.
- **Presence is not filled.** The store can map each online player to its
  session in Redis, but the core does not record players there yet.
- **Limits on clients have gaps.** The server caps its connections and
  sessions and the memory it keeps for replays, and it paces each connection
  ([protocol.md](protocol.md#limits-on-a-client)). Lobby events and room
  creations past the room buffer get `rate_limited` ([lobby.md](lobby.md)), as
  do one-way messages past what the next tick can carry
  ([real-time.md](real-time.md)) and messages that a busy room does not take
  within a second. The limits have no settings yet. Nothing limits how many
  rooms a client creates over time, and nothing is limited per IP address, so
  one machine can use up the connections or sessions. Put a proxy or firewall
  in front for public servers.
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
