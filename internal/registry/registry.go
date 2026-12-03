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
// expires. The directory can always be rebuilt from memory, so a failed
// directory write is logged, not returned.
type Registry struct {
	dir    *store.RoomDirectory
	ttl    time.Duration
	logger *slog.Logger

	mu    sync.Mutex
	rooms map[uint64]Room
	last  uint64 // last ID handed out without a directory

	// dirMu orders directory writes, so a refresh never lists a room
	// again after its removal.
	dirMu sync.Mutex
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
	return &Registry{dir: dir, ttl: ttl, logger: logger, rooms: make(map[uint64]Room)}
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
	r.mu.Unlock()
	r.put(room.ID)
}

// SetPlayers records how many players are in room id.
func (r *Registry) SetPlayers(id uint64, n int) {
	r.mu.Lock()
	room, ok := r.rooms[id]
	if ok {
		room.Players = n
		r.rooms[id] = room
	}
	r.mu.Unlock()
	if ok {
		r.put(id)
	}
}

// Remove forgets room id.
func (r *Registry) Remove(id uint64) {
	r.mu.Lock()
	_, ok := r.rooms[id]
	delete(r.rooms, id)
	r.mu.Unlock()
	if !ok || r.dir == nil {
		return
	}
	r.dirMu.Lock()
	defer r.dirMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), directoryTimeout)
	defer cancel()
	if _, err := r.dir.Remove(ctx, id); err != nil {
		r.logger.Warn("removing a room from the directory", "room", id, "err", err)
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

// Run refreshes the directory entries of every room until ctx ends. It
// returns at once when the registry has no directory.
func (r *Registry) Run(ctx context.Context) {
	if r.dir == nil {
		return
	}
	t := time.NewTicker(r.ttl / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for _, room := range r.Rooms() {
				r.put(room.ID)
			}
		}
	}
}

// put lists room id in the directory as the registry now knows it, unless
// it has been removed.
func (r *Registry) put(id uint64) {
	if r.dir == nil {
		return
	}
	r.dirMu.Lock()
	defer r.dirMu.Unlock()
	room, ok := r.Get(id)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), directoryTimeout)
	defer cancel()
	if err := r.dir.Put(ctx, room, r.ttl); err != nil {
		r.logger.Warn("listing a room in the directory", "room", room.ID, "err", err)
	}
}
