package store

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultPresencePrefix starts the Redis key of every player's presence.
const DefaultPresencePrefix = "gopherserver:presence:"

// Presence records which players are online and the session each one is
// connected with. Each entry has a time to live, so a player whose server
// crashed goes offline on its own once the entry is no longer refreshed.
//
// Each player is a string key holding the session ID.
type Presence struct {
	rdb    redis.UniversalClient
	prefix string
}

// NewPresence returns presence on rdb whose keys start with prefix; an empty
// prefix means DefaultPresencePrefix.
func NewPresence(rdb redis.UniversalClient, prefix string) *Presence {
	if prefix == "" {
		prefix = DefaultPresencePrefix
	}
	return &Presence{rdb: rdb, prefix: prefix}
}

func (p *Presence) key(player string) string { return p.prefix + player }

// SetOnline marks player online with session for ttl, replacing any
// session recorded before.
func (p *Presence) SetOnline(ctx context.Context, player, session string, ttl time.Duration) error {
	return p.rdb.Set(ctx, p.key(player), session, ttl).Err()
}

var touchPresenceScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)

// Touch resets the time to live of player's presence while session is still
// the one recorded, and reports whether it was.
func (p *Presence) Touch(ctx context.Context, player, session string, ttl time.Duration) (bool, error) {
	n, err := touchPresenceScript.Run(ctx, p.rdb, []string{p.key(player)}, session, ttl.Milliseconds()).Int()
	return n == 1, err
}

var clearPresenceScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`)

// SetOffline marks player offline if session is still the one recorded, so
// an old session ending never hides a newer one, and reports whether it was.
func (p *Presence) SetOffline(ctx context.Context, player, session string) (bool, error) {
	n, err := clearPresenceScript.Run(ctx, p.rdb, []string{p.key(player)}, session).Int()
	return n == 1, err
}

// Session returns the session player is online with, and false when the
// player is offline.
func (p *Presence) Session(ctx context.Context, player string) (string, bool, error) {
	s, err := p.rdb.Get(ctx, p.key(player)).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return s, true, nil
}
