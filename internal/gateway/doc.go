// Package gateway accepts client connections over TCP, WebSocket and UDP and
// owns their sessions. Every session carries a resume token, so a client that
// reconnects continues its session instead of starting a new one.
package gateway
