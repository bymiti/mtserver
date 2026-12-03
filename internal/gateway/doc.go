// Package gateway accepts client connections over TCP and WebSocket and
// owns their sessions.
//
// A session outlives its connection. Every welcome and resumed hands the
// client a new resume token, kept in Redis as a digest with a time to live.
// The token a resume used keeps working until the client sends its first
// message on the resumed connection, so a resumed reply lost to a drop does
// not lose the session. The session itself, with the messages the client
// has not acknowledged yet, stays in memory for the resume window after a
// drop, so a client that reconnects in time continues where it left off.
// At shutdown each session's state moves to Redis next to its token, and
// the next server restores it when the client resumes there.
//
// Sessions reach rooms and games through the router, and rooms reach a
// session through its bus address, bus.Session(id).
package gateway
