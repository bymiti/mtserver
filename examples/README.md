# Examples

Example games for gopherserver, built with the Go SDK in `sdk/go`. Each
example lives in its own folder, with its game logic in a package and a
command under `cmd/`, which builds as a game process or, with
`GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared`, as a WASM module.

- [tictactoe](tictactoe): a turn-based game for two players, with a turn
  timer and match results saved in the store.
- [arena](arena): a real-time game where players steer on a plane, with
  ticks at 20 Hz, state sent over UDP, and a load test in
  [arena/load](arena/load) run by `cmd/arenaload`.
