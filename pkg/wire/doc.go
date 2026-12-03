// Package wire is gopherserver's binary encoding: length-prefixed frames and
// the typed values carried inside them. It is shared by the client protocol,
// the game contract and the SDKs, and depends only on the standard library.
//
// The encoding is canonical: every value has exactly one valid encoding, and
// the decoder rejects any other. docs/protocol.md is the specification.
package wire
