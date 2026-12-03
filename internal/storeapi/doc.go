// Package storeapi serves the store API to games over a Unix socket. It
// carries the protocol's frames and request, reply and error messages
// (docs/protocol.md) with no handshake: each request names a store call and
// is answered once that call has returned, so a reply to a write means the
// write is committed. docs/architecture.md, "Store API", lists the calls.
package storeapi
