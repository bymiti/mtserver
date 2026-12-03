// Package router delivers client messages to rooms and room messages to
// clients. Rooms, games and players are addressed by ID, never by in-memory
// reference, so any of them can later run on another node.
package router
