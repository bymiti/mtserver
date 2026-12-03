// Package runtime hosts games. A game runs as its own OS process that
// listens on a Unix socket, which the runtime starts or attaches to and
// keeps reachable, or as a WASM module, which the runtime runs on wazero
// with one instance per room. Either way the runtime creates the game's
// rooms and carries the game contract's events and host calls
// (docs/game-contract.md) between the game, its rooms and their players.
// A game process that crashes closes only its own rooms; a WASM instance
// that traps closes only its room.
package runtime
