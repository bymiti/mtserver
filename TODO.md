# TODO

Next work, deferred for now. What users notice of it is in
[docs/known-issues.md](docs/known-issues.md).

## Server

- Clustering: membership, room placement, failure detection; built-in and
  Kubernetes backends.
- Player login: an HTTP hook the gateway calls with what a client sends in its
  hello, and an account ID on the session. Then fill presence.
- Built-in TLS for TCP and WebSocket, reloading its certificate.
- Limits per IP address, with trusted proxies, `X-Forwarded-For` and the PROXY
  protocol.
- Separate rate limits by type of request, bans, and a hint when to retry.
- Metrics, a readiness endpoint, and a listener of their own for both.
- JSON logs, and the lines of go-redis and the Go SDK in the server's format.
- A setting for the UDP host and port that clients are told, and one to turn UDP
  off.
- Count open rooms instead of scanning them for each room creation. A creation
  takes about 1.7 ms with 10,000 rooms open.

## Games

- Detect a hung game process, without killing one that works for a long time.
- Store: a revision on values, so a write can require that nothing changed, and
  a key on `match.put`, so a repeat records nothing.
- Go SDK: calls for player records and for reading a match.
- A test host for games in Go.
- Arguments for the game processes the server starts.
- Unloading a WASM version while one of its rooms is being created leaves that
  room open. Mark the version as stopped, under the game's lock, before its rooms
  are collected, and check the mark in the last step of a creation.
- A setting for a compile cache for WASM modules, which are compiled again at each
  start and update.
- An error code of its own for a game that is still starting.

## Updates and operation

- Take over from a core that uses the previous handover format, tested with
  recorded handovers.
- Raise the room ID counter at start to the highest room in the match results,
  in case Redis lost it.
- An `mtserver admin` command, so the admin API needs no helper container.

## Clients and releases

- Client SDK in C# for Unity, and a public client package in Go.
- JavaScript client: compressed messages, generated type files, abort signals,
  sending again after a frame limit, page visibility, and resuming after a page
  reload. Publish it on npm.
- Archives of prebuilt programs, and a moving image tag for prereleases.
