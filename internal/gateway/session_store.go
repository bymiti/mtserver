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

// SessionStore keeps each session's resume tokens in Redis, with a time to
// live, so a dropped session can be resumed until it expires. It stores
// only SHA-256 digests of tokens, never the tokens themselves. A session
// stopped at shutdown also leaves its saved state there, for the next
// server to restore.
//
// Each session is a hash with these fields:
//   - token: the digest of the token the client last used or confirmed
//   - pending: the digest of the token sent in the last resumed reply,
//     until the client confirms it got that reply
//   - state: the saved session state, while no server holds the session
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

var createScript = redis.NewScript(`
if redis.call("EXISTS", KEYS[1]) == 1 then
  return 0
end
redis.call("HSET", KEYS[1], "token", ARGV[1])
redis.call("PEXPIRE", KEYS[1], ARGV[2])
return 1
`)

// Create records a new session with its first token. It fails if the
// session ID is already taken.
func (s *SessionStore) Create(ctx context.Context, id string, token []byte, ttl time.Duration) error {
	ok, err := createScript.Run(ctx, s.rdb, []string{s.key(id)}, digest(token), ttl.Milliseconds()).Int()
	if err != nil {
		return err
	}
	if ok != 1 {
		return fmt.Errorf("gateway: session %q already exists", id)
	}
	return nil
}

// rotateScript accepts the session's current token or its pending one,
// makes the presented token current and the new one pending. A token the
// client may not have received never replaces the one it holds. When
// claiming, it also takes the saved state out of the hash, so only one
// server restores it.
var rotateScript = redis.NewScript(`
local current = redis.call("HGET", KEYS[1], "token")
if not current then
  return false
end
if ARGV[1] ~= current and ARGV[1] ~= redis.call("HGET", KEYS[1], "pending") then
  return false
end
redis.call("HSET", KEYS[1], "token", ARGV[1], "pending", ARGV[2])
redis.call("PEXPIRE", KEYS[1], ARGV[3])
if ARGV[4] ~= "1" then
  return ""
end
local state = redis.call("HGET", KEYS[1], "state")
if not state then
  return ""
end
redis.call("HDEL", KEYS[1], "state")
return state
`)

// Rotate checks the token presented against the session and makes next
// its pending token, resetting its time to live. presented may be the
// current token or the pending one. It keeps working until Confirm, so a
// client that never got next can try again with it. Rotate fails with
// ErrTokenMismatch when presented is neither.
//
// With claim set it also removes and returns the session's saved state,
// which is nil when there is none.
func (s *SessionStore) Rotate(ctx context.Context, id string, presented, next []byte, ttl time.Duration, claim bool) ([]byte, error) {
	flag := "0"
	if claim {
		flag = "1"
	}
	state, err := rotateScript.Run(ctx, s.rdb, []string{s.key(id)},
		digest(presented), digest(next), ttl.Milliseconds(), flag).Text()
	if errors.Is(err, redis.Nil) {
		return nil, ErrTokenMismatch
	}
	if err != nil {
		return nil, err
	}
	if state == "" {
		return nil, nil
	}
	return []byte(state), nil
}

var confirmScript = redis.NewScript(`
if redis.call("HGET", KEYS[1], "pending") == ARGV[1] then
  redis.call("HSET", KEYS[1], "token", ARGV[1])
  redis.call("HDEL", KEYS[1], "pending")
  return 1
end
return 0
`)

// Confirm makes the pending token the session's only token once the client
// has shown it got it; the token it replaces stops working. It does nothing
// when token is no longer the pending one.
func (s *SessionStore) Confirm(ctx context.Context, id string, token []byte) error {
	return confirmScript.Run(ctx, s.rdb, []string{s.key(id)}, digest(token)).Err()
}

var saveScript = redis.NewScript(`
if redis.call("EXISTS", KEYS[1]) == 0 then
  return 0
end
redis.call("HSET", KEYS[1], "state", ARGV[1])
return 1
`)

// SaveState stores the state of a session that no server holds any more,
// for the next one to restore. It keeps the session's time to live, and
// does nothing when the session has already expired.
func (s *SessionStore) SaveState(ctx context.Context, id string, state []byte) error {
	return saveScript.Run(ctx, s.rdb, []string{s.key(id)}, state).Err()
}

var takeStateScript = redis.NewScript(`
local state = redis.call("HGET", KEYS[1], "state")
if not state then
  return false
end
redis.call("HDEL", KEYS[1], "state")
return state
`)

// TakeState removes and returns the state a stopped server saved for the
// session, or nil when there is none, for a server that takes over the
// session before its client resumes. The token stays as it is.
func (s *SessionStore) TakeState(ctx context.Context, id string) ([]byte, error) {
	state, err := takeStateScript.Run(ctx, s.rdb, []string{s.key(id)}).Text()
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return []byte(state), nil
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
