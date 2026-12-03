package store

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultRoomPrefix starts the Redis key of every room directory entry.
const DefaultRoomPrefix = "gopherserver:rooms:"

// Room is one room directory entry.
type Room struct {
	ID       uint64
	Game     string // name of the game the room runs
	Version  string // version of that game
	Location string // where the room runs, such as a game process or the WASM host
	Players  int    // players in the room
}

// RoomDirectory lists the rooms that exist, so they can be found by ID or
// by game. Each entry has a time to live that its owner keeps refreshing,
// so rooms of a crashed server drop out on their own.
//
// Each room is a hash under room:<id>, and each game has a sorted set
// game:<name> of its room IDs, scored by when the entry expires in the
// Redis server's clock. Listing a game drops the IDs whose entry expired.
type RoomDirectory struct {
	rdb    redis.UniversalClient
	prefix string
}

// NewRoomDirectory returns a directory on rdb whose keys start with prefix;
// an empty prefix means DefaultRoomPrefix.
func NewRoomDirectory(rdb redis.UniversalClient, prefix string) *RoomDirectory {
	if prefix == "" {
		prefix = DefaultRoomPrefix
	}
	return &RoomDirectory{rdb: rdb, prefix: prefix}
}

func (d *RoomDirectory) roomKey(id uint64) string {
	return d.prefix + "room:" + strconv.FormatUint(id, 10)
}

func (d *RoomDirectory) gameKey(game string) string { return d.prefix + "game:" + game }

// nowMillis is the Redis server's clock in milliseconds, for scripts.
const nowMillis = `
local t = redis.call("TIME")
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
`

// putRoomScript writes the entry and indexes it under its game, moving it
// out of the index of a game it was listed under before.
var putRoomScript = redis.NewScript(nowMillis + `
local old = redis.call("HGET", KEYS[1], "game")
if old and old ~= ARGV[2] then
  redis.call("ZREM", ARGV[7] .. old, ARGV[1])
end
redis.call("HSET", KEYS[1], "game", ARGV[2], "version", ARGV[3], "location", ARGV[4], "players", ARGV[5])
redis.call("PEXPIRE", KEYS[1], ARGV[6])
redis.call("ZADD", KEYS[2], now + tonumber(ARGV[6]), ARGV[1])
return 1
`)

// Put adds or replaces the entry for r, which expires after ttl unless put
// again.
func (d *RoomDirectory) Put(ctx context.Context, r Room, ttl time.Duration) error {
	if r.ID == 0 {
		return fmt.Errorf("%w: room ID 0", ErrInvalid)
	}
	if err := checkText("game", r.Game, MaxGameLen); err != nil {
		return err
	}
	if ttl.Milliseconds() < 1 {
		return fmt.Errorf("%w: time to live %v", ErrInvalid, ttl)
	}
	id := strconv.FormatUint(r.ID, 10)
	return putRoomScript.Run(ctx, d.rdb, []string{d.roomKey(r.ID), d.gameKey(r.Game)},
		id, r.Game, r.Version, r.Location, r.Players, ttl.Milliseconds(), d.prefix+"game:").Err()
}

var removeRoomScript = redis.NewScript(`
local game = redis.call("HGET", KEYS[1], "game")
if game then
  redis.call("ZREM", ARGV[2] .. game, ARGV[1])
end
return redis.call("DEL", KEYS[1])
`)

// Remove deletes the entry for room id and reports whether it existed.
func (d *RoomDirectory) Remove(ctx context.Context, id uint64) (bool, error) {
	n, err := removeRoomScript.Run(ctx, d.rdb, []string{d.roomKey(id)},
		strconv.FormatUint(id, 10), d.prefix+"game:").Int()
	return n == 1, err
}

// NewID returns a room ID no earlier call returned, counting from 1, so
// room IDs stay unique across core restarts.
func (d *RoomDirectory) NewID(ctx context.Context) (uint64, error) {
	n, err := d.rdb.Incr(ctx, d.prefix+"next_id").Uint64()
	if err != nil {
		return 0, err
	}
	return n, nil
}

// Get returns the entry for room id, and false when there is none.
func (d *RoomDirectory) Get(ctx context.Context, id uint64) (Room, bool, error) {
	h, err := d.rdb.HGetAll(ctx, d.roomKey(id)).Result()
	if err != nil {
		return Room{}, false, err
	}
	if len(h) == 0 {
		return Room{}, false, nil
	}
	r, err := roomFromHash(id, h)
	return r, err == nil, err
}

var pruneGameScript = redis.NewScript(nowMillis + `
redis.call("ZREMRANGEBYSCORE", KEYS[1], "-inf", now)
return redis.call("ZRANGE", KEYS[1], 0, -1)
`)

// List returns the rooms of game, in ascending room ID order.
func (d *RoomDirectory) List(ctx context.Context, game string) ([]Room, error) {
	ids, err := pruneGameScript.Run(ctx, d.rdb, []string{d.gameKey(game)}).StringSlice()
	if err != nil {
		return nil, err
	}
	cmds := make([]*redis.MapStringStringCmd, len(ids))
	_, err = d.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, s := range ids {
			cmds[i] = p.HGetAll(ctx, d.prefix+"room:"+s)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	rooms := make([]Room, 0, len(ids))
	for i, s := range ids {
		h := cmds[i].Val()
		if len(h) == 0 || h["game"] != game {
			continue // expired or moved since the index was read
		}
		id, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("store: room directory: bad room ID %q", s)
		}
		r, err := roomFromHash(id, h)
		if err != nil {
			return nil, err
		}
		rooms = append(rooms, r)
	}
	slices.SortFunc(rooms, func(a, b Room) int { return cmp.Compare(a.ID, b.ID) })
	return rooms, nil
}

func roomFromHash(id uint64, h map[string]string) (Room, error) {
	players, err := strconv.Atoi(h["players"])
	if err != nil {
		return Room{}, errors.New("store: room directory: bad player count")
	}
	return Room{ID: id, Game: h["game"], Version: h["version"], Location: h["location"], Players: players}, nil
}
