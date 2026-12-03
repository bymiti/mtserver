// Package bus defines the message bus that every part of the core uses to
// talk to the others. The single-node build uses an in-process
// implementation; a networked one can replace it without changing game code.
package bus
