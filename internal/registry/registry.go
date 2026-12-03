package registry

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/goforgames/gopherserver/internal/store"
)

// DefaultTTL is how long a room directory entry lives unless refreshed.
const DefaultTTL = 30 * time.Second

// directoryTimeout bounds one call to the room directory.
const directoryTimeout = 5 * time.Second

// Room is one room the registry knows: the game and game version that run
// it, where it runs, and how many players are in it.
type Room = store.Room

// Registry keeps the rooms of this core in memory and, when it has a room
// directory, lists them there too, refreshing each entry before it
// expires. Callers never wait on the directory: a change marks the room,
// and Run writes it from one goroutine. The directory can always be
// rebuilt from memory, so a failed directory write is logged, not
// returned.
type Registry struct {
	dir    *store.RoomDirectory
	ttl    time.Duration
	logger *slog.Logger

	mu    sync.Mutex
	rooms map[uint64]Room
	last  uint64              // last ID handed out without a directory
	dirty map[uint64]struct{} // rooms whose directory entry is out of date

	wake chan struct{} // signals Run that rooms are dirty
}

// New returns a registry that lists rooms in dir with entries living ttl;
// a nil dir keeps rooms in memory only and numbers them from 1. A zero ttl
// means DefaultTTL.
func New(dir *store.RoomDirectory, ttl time.Duration, logger *slog.Logger) *Registry {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Registry{
		dir: dir, ttl: ttl, logger: logger,
		rooms: make(map[uint64]Room), dirty: make(map[uint64]struct{}),
		wake: make(chan struct{}, 1),
	}
}

// NewID returns an ID for a new room.
func (r *Registry) NewID(ctx context.Context) (uint64, error) {
	if r.dir != nil {
		return r.dir.NewID(ctx)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.last++
	return r.last, nil
}

// Add records room.
func (r *Registry) Add(room Room) {
	r.mu.Lock()
	r.rooms[room.ID] = room
	r.markLocked(room.ID)
	r.mu.Unlock()
	r.signal()
}

// SetPlayers records how many players are in room id.
func (r *Registry) SetPlayers(id uint64, n int) {
	r.mu.Lock()
	room, ok := r.rooms[id]
	if ok {
		room.Players = n
		r.rooms[id] = room
		r.markLocked(id)
	}
	r.mu.Unlock()
	if ok {
		r.signal()
	}
}

// Remove forgets room id.
func (r *Registry) Remove(id uint64) {
	r.mu.Lock()
	_, ok := r.rooms[id]
	delete(r.rooms, id)
	if ok {
		r.markLocked(id)
	}
	r.mu.Unlock()
	if ok {
		r.signal()
	}
}

// Get returns room id, and false when the registry does not know it.
func (r *Registry) Get(id uint64) (Room, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	room, ok := r.rooms[id]
	return room, ok
}

// Rooms returns every room, in ascending ID order.
func (r *Registry) Rooms() []Room {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := slices.Sorted(maps.Keys(r.rooms))
	out := make([]Room, len(ids))
	for i, id := range ids {
		out[i] = r.rooms[id]
	}
	return out
}

// Run writes room changes to the directory and refreshes every room's
// entry, until ctx ends. It then writes the changes still waiting, within
// directoryTimeout, and returns. Changes made after Run returns stay in
// memory only. It returns at once when the registry has no directory.
func (r *Registry) Run(ctx context.Context) {
	if r.dir == nil {
		return
	}
	t := time.NewTicker(r.ttl / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.Background(), directoryTimeout)
			defer cancel()
			r.flush(fctx, nil)
			return
		// A write under way when ctx ends still completes, so the change
		// it carries is not lost; the rest waits for the final flush.
		case <-r.wake:
			r.flush(context.Background(), ctx.Done())
		case <-t.C:
			for _, room := range r.Rooms() {
				if ctx.Err() != nil {
					break
				}
				r.write(context.Background(), room.ID)
			}
		}
	}
}

func (r *Registry) markLocked(id uint64) {
	if r.dir != nil {
		r.dirty[id] = struct{}{}
	}
}

func (r *Registry) signal() {
	if r.dir == nil {
		return
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// flush writes every room marked since the last flush. Once stop closes
// it marks the rooms it has not written again and returns.
func (r *Registry) flush(ctx context.Context, stop <-chan struct{}) {
	r.mu.Lock()
	ids := slices.Sorted(maps.Keys(r.dirty))
	clear(r.dirty)
	r.mu.Unlock()
	for i, id := range ids {
		select {
		case <-stop:
			r.mu.Lock()
			for _, id := range ids[i:] {
				r.dirty[id] = struct{}{}
			}
			r.mu.Unlock()
			return
		default:
		}
		r.write(ctx, id)
	}
}

// write brings room id's directory entry in line with memory: it lists the
// room as the registry now knows it, or removes it once it is gone. Only
// Run writes, so a write never lists a room again after its removal.
func (r *Registry) write(ctx context.Context, id uint64) {
	ctx, cancel := context.WithTimeout(ctx, directoryTimeout)
	defer cancel()
	room, ok := r.Get(id)
	if !ok {
		if _, err := r.dir.Remove(ctx, id); err != nil {
			r.logger.Warn("removing a room from the directory", "room", id, "err", err)
		}
		return
	}
	if err := r.dir.Put(ctx, room, r.ttl); err != nil {
		r.logger.Warn("listing a room in the directory", "room", room.ID, "err", err)
	}
}
