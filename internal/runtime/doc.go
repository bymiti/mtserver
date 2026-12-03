// Package runtime hosts game processes. Each game runs as its own OS
// process that listens on a Unix socket; the runtime starts it or attaches
// to it, keeps it reachable, creates its rooms and carries the game
// contract's events and host calls (docs/game-contract.md) between the
// game, its rooms and their players. A game that crashes closes only its
// own rooms.
package runtime
