// Package gateway accepts client connections over TCP and WebSocket and
// owns their sessions.
//
// A session outlives its connection. Every welcome and resumed hands the
// client a new single-use resume token, kept in Redis as a digest with a
// time to live. The session itself, with the messages the client has not
// acknowledged yet, stays in memory for the resume window after a drop, so
// a client that reconnects in time continues where it left off.
//
// Sessions reach rooms and games through the router, and rooms reach a
// session through its bus address, bus.Session(id).
package gateway
