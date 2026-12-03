package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultKeyPrefix starts the Redis key of every session.
const DefaultKeyPrefix = "gopherserver:session:"

// ErrTokenMismatch reports a session that is unknown, expired, or holds a
// different token.
var ErrTokenMismatch = errors.New("gateway: session token does not match")

// SessionStore keeps each session's current resume token in Redis, with a
// time to live, so a dropped session can be resumed until it expires. It
// stores only a SHA-256 digest of the token, never the token itself.
type SessionStore struct {
	rdb    redis.UniversalClient
	prefix string
}

// NewSessionStore returns a store on rdb whose keys start with prefix; an
// empty prefix means DefaultKeyPrefix.
func NewSessionStore(rdb redis.UniversalClient, prefix string) *SessionStore {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return &SessionStore{rdb: rdb, prefix: prefix}
}

func (s *SessionStore) key(id string) string { return s.prefix + id }

func digest(token []byte) string {
	sum := sha256.Sum256(token)
	return hex.EncodeToString(sum[:])
}

// Create records a new session with its first token. It fails if the
// session ID is already taken.
func (s *SessionStore) Create(ctx context.Context, id string, token []byte, ttl time.Duration) error {
	err := s.rdb.SetArgs(ctx, s.key(id), digest(token), redis.SetArgs{Mode: "NX", TTL: ttl}).Err()
	if errors.Is(err, redis.Nil) {
		return fmt.Errorf("gateway: session %q already exists", id)
	}
	return err
}

// rotateScript replaces the token digest only when the old one matches, so
// each token works once even when two resumes race.
var rotateScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  redis.call("SET", KEYS[1], ARGV[2], "PX", ARGV[3])
  return 1
end
return 0
`)

// Rotate replaces the session's token old with next and resets its time to
// live. It fails with ErrTokenMismatch when old is not the current token.
func (s *SessionStore) Rotate(ctx context.Context, id string, old, next []byte, ttl time.Duration) error {
	ok, err := rotateScript.Run(ctx, s.rdb, []string{s.key(id)}, digest(old), digest(next), ttl.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if ok != 1 {
		return ErrTokenMismatch
	}
	return nil
}

// Touch resets the session's time to live. A session that no longer exists
// stays gone.
func (s *SessionStore) Touch(ctx context.Context, id string, ttl time.Duration) error {
	return s.rdb.PExpire(ctx, s.key(id), ttl).Err()
}

// Delete ends the session, so its token stops working.
func (s *SessionStore) Delete(ctx context.Context, id string) error {
	return s.rdb.Del(ctx, s.key(id)).Err()
}

// TTL returns how long the session has left, or a negative duration when it
// does not exist.
func (s *SessionStore) TTL(ctx context.Context, id string) (time.Duration, error) {
	return s.rdb.PTTL(ctx, s.key(id)).Result()
}
