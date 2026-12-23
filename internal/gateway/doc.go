// Package gateway accepts client connections over TCP and WebSocket and
// owns their sessions, and carries their datagrams over UDP.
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
// A session can bind UDP with the request udp.bind on its connection. Its
// one-way messages then may come in datagrams, each authenticated with the
// binding's key and taken once by its sequence number, and messages for
// it marked unreliable go out in datagrams once the client has confirmed
// its address by answering a challenge. Datagrams stay out of the session's
// numbering and replay, and the binding lives as long as the session on
// this server.
//
// Sessions reach rooms and games through the router, and rooms reach a
// session through its bus address, bus.Session(id).
package gateway
