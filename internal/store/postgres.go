package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/goforgames/gopherserver/pkg/wire"
)

// Limits on names and keys, in bytes.
const (
	MaxGameLen     = 64  // longest game name
	MaxKeyLen      = 255 // longest key in a game's namespace
	MaxPlayerIDLen = 64  // longest player ID
	MaxPlayerName  = 255 // longest player name
)

// Errors returned by a Store.
var (
	// ErrNotFound reports a key, player or match the store does not hold.
	ErrNotFound = errors.New("store: not found")
	// ErrInvalid reports an argument the store does not accept, such as an
	// empty game name or a value the wire encoding cannot hold.
	ErrInvalid = errors.New("store: invalid argument")
)

// Store keeps important data in Postgres: values each game saves in its own
// namespace, player records and match results. Values are any value the
// wire encoding holds, stored in that encoding so they read back with the
// same types. Every write returns only after Postgres has committed it.
type Store struct {
	pool *pgxpool.Pool
}

// New returns a store on pool. The schema must be in place; see Migrate.
func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func checkText(what, s string, maxLen int) error {
	switch {
	case s == "":
		return fmt.Errorf("%w: %s is empty", ErrInvalid, what)
	case len(s) > maxLen:
		return fmt.Errorf("%w: %s is longer than %d bytes", ErrInvalid, what, maxLen)
	case !utf8.ValidString(s):
		return fmt.Errorf("%w: %s is not valid UTF-8", ErrInvalid, what)
	}
	return nil
}

func checkGameKey(game, key string) error {
	return errors.Join(checkText("game", game, MaxGameLen), checkText("key", key, MaxKeyLen))
}

func encode(v any) ([]byte, error) {
	b, err := wire.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return b, nil
}

func decode(b []byte) (any, error) {
	v, err := wire.Unmarshal(b)
	if err != nil {
		return nil, fmt.Errorf("store: stored value: %w", err)
	}
	return v, nil
}

// Put saves value under key in game's namespace, replacing any value there.
func (s *Store) Put(ctx context.Context, game, key string, value any) error {
	if err := checkGameKey(game, key); err != nil {
		return err
	}
	b, err := encode(value)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `INSERT INTO game_values (game, key, value) VALUES ($1, $2, $3)
		ON CONFLICT (game, key) DO UPDATE SET value = EXCLUDED.value, updated_at = now()`,
		game, key, b)
	if err != nil {
		return fmt.Errorf("store: put: %w", err)
	}
	return nil
}

// Get returns the value under key in game's namespace, or ErrNotFound.
func (s *Store) Get(ctx context.Context, game, key string) (any, error) {
	if err := checkGameKey(game, key); err != nil {
		return nil, err
	}
	var b []byte
	err := s.pool.QueryRow(ctx, "SELECT value FROM game_values WHERE game = $1 AND key = $2", game, key).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: get: %w", err)
	}
	return decode(b)
}

// Delete removes key from game's namespace and reports whether it was there.
func (s *Store) Delete(ctx context.Context, game, key string) (bool, error) {
	if err := checkGameKey(game, key); err != nil {
		return false, err
	}
	tag, err := s.pool.Exec(ctx, "DELETE FROM game_values WHERE game = $1 AND key = $2", game, key)
	if err != nil {
		return false, fmt.Errorf("store: delete: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// Player is a player record, shared by every game.
type Player struct {
	ID   string
	Name string
	Data any // any wire value, such as a map of profile fields
}

// PutPlayer saves p, creating the record or replacing its name and data.
func (s *Store) PutPlayer(ctx context.Context, p Player) error {
	if err := errors.Join(checkText("player ID", p.ID, MaxPlayerIDLen), checkText("player name", p.Name, MaxPlayerName)); err != nil {
		return err
	}
	b, err := encode(p.Data)
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `INSERT INTO players (id, name, data) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, data = EXCLUDED.data, updated_at = now()`,
		p.ID, p.Name, b)
	if err != nil {
		return fmt.Errorf("store: put player: %w", err)
	}
	return nil
}

// GetPlayer returns the player with the given ID, or ErrNotFound.
func (s *Store) GetPlayer(ctx context.Context, id string) (Player, error) {
	if err := checkText("player ID", id, MaxPlayerIDLen); err != nil {
		return Player{}, err
	}
	p := Player{ID: id}
	var b []byte
	err := s.pool.QueryRow(ctx, "SELECT name, data FROM players WHERE id = $1", id).Scan(&p.Name, &b)
	if errors.Is(err, pgx.ErrNoRows) {
		return Player{}, ErrNotFound
	}
	if err != nil {
		return Player{}, fmt.Errorf("store: get player: %w", err)
	}
	if p.Data, err = decode(b); err != nil {
		return Player{}, err
	}
	return p, nil
}

// Match is the result of one finished match.
type Match struct {
	ID      uint64 // assigned by RecordMatch
	Game    string
	Room    uint64 // the room the match ran in
	Players []string
	Result  any // any wire value, such as scores by player
	EndedAt time.Time
}

// RecordMatch saves m and returns the ID it was given. m.ID is ignored, and
// a zero m.EndedAt means now.
func (s *Store) RecordMatch(ctx context.Context, m Match) (uint64, error) {
	if err := checkText("game", m.Game, MaxGameLen); err != nil {
		return 0, err
	}
	if m.Room == 0 || m.Room > math.MaxInt64 {
		return 0, fmt.Errorf("%w: room ID %d", ErrInvalid, m.Room)
	}
	for _, p := range m.Players {
		if err := checkText("player ID", p, MaxPlayerIDLen); err != nil {
			return 0, err
		}
	}
	b, err := encode(m.Result)
	if err != nil {
		return 0, err
	}
	players := m.Players
	if players == nil {
		players = []string{}
	}
	var ended any // NULL keeps the column default, now()
	if !m.EndedAt.IsZero() {
		ended = m.EndedAt
	}
	var id int64
	err = s.pool.QueryRow(ctx, `INSERT INTO match_results (game, room, players, result, ended_at)
		VALUES ($1, $2, $3, $4, COALESCE($5::timestamptz, now())) RETURNING id`,
		m.Game, int64(m.Room), players, b, ended).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("store: record match: %w", err)
	}
	return uint64(id), nil
}

// GetMatch returns the match result with the given ID, or ErrNotFound.
func (s *Store) GetMatch(ctx context.Context, id uint64) (Match, error) {
	if id == 0 || id > math.MaxInt64 {
		return Match{}, ErrNotFound
	}
	m := Match{ID: id}
	var room int64
	var b []byte
	err := s.pool.QueryRow(ctx, "SELECT game, room, players, result, ended_at FROM match_results WHERE id = $1",
		int64(id)).Scan(&m.Game, &room, &m.Players, &b, &m.EndedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Match{}, ErrNotFound
	}
	if err != nil {
		return Match{}, fmt.Errorf("store: get match: %w", err)
	}
	m.Room = uint64(room)
	if m.Result, err = decode(b); err != nil {
		return Match{}, err
	}
	return m, nil
}
