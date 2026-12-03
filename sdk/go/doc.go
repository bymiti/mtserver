// Package sdk is the Go SDK for writing gopherserver games. It is a thin
// layer over the game contract: it decodes events from the host and encodes
// host calls such as send, broadcast, store access, timers and logging.
//
// A game built with it runs as a game process, or as a WASM module when
// compiled with GOOS=wasip1 GOARCH=wasm.
package sdk
