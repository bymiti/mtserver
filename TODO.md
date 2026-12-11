# TODO

Decisions and next work, deferred for now.

## Decisions

- [ ] **WASM end-to-end test timing.** `TestArenaUnderLoad/wasm` and
  `TestTicTacToeWASMEndToEnd` in `cmd/mtserver` compile the WASM module
  cold inside a 20 s wait (about 13.5 s on 2 cores under `-race`), so they can
  flake on slow CI runners. Options: wait on game readiness through the admin
  API (`GET /games` version status), or add a server setting for a WASM
  compile cache.
- [ ] **Busy-room backpressure.** A client message to a room whose buffer is
  full stalls that client's connection for up to the write timeout (10 s),
  then answers `internal`; it also delays its messages to other rooms and can
  hold up a core handover. Option: refuse at once with `rate_limited`, which
  needs a non-blocking reliable publish on the bus.

- [ ] **WASM game ABI names.** Rename the import module `gopher` and the
  export `gopher_event`, or keep them; renaming breaks every existing WASM
  game.

## Next work (pick one)

- [ ] Client SDKs: JS/TS for the web, C# for Unity.
- [ ] Per-client rate limits: connections, room creations, requests.
- [ ] Clustering: membership, room placement, failure detection; built-in and
  Kubernetes backends.
