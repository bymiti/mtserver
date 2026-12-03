// Package bus defines the message bus that every part of the core uses to
// talk to the others. Parts are addressed by ID, never by in-memory
// reference. The single-node build uses the in-process Local bus; a
// networked one can replace it without changing game code.
package bus
