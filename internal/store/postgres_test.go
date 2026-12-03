package store

import (
	"context"
	"crypto/rand"
	"errors"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// runID sets this run's games and players apart, so runs sharing the dev
// database never see each other's rows.
var runID = rand.Text()[:12]

// testStore returns a migrated store on the test Postgres, or skips the test
// when it is not configured. Rows of game are deleted when the test ends.
func testStore(t *testing.T) (*Store, *pgxpool.Pool) {
	t.Helper()
	url := envOrSkip(t, "GOPHERSERVER_TEST_POSTGRES_URL")
	pool, err := OpenPostgres(testContext(t), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := Migrate(testContext(t), pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return New(pool), pool
}

// testGame returns a game name unique to this run and test, and deletes its
// rows when the test ends.
func testGame(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	game := "test-" + runID + "-" + t.Name()
	if len(game) > MaxGameLen {
		game = game[:MaxGameLen]
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, "DELETE FROM game_values WHERE game = $1", game)
		_, _ = pool.Exec(ctx, "DELETE FROM match_results WHERE game = $1", game)
	})
	return game
}

func TestMigrateIsIdempotentAndConcurrent(t *testing.T) {
	_, pool := testStore(t)
	var wg sync.WaitGroup
	errs := make([]error, 4)
	for i := range errs {
		wg.Go(func() { errs[i] = Migrate(testContext(t), pool) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatalf("Migrate: %v", err)
		}
	}
	var n int
	if err := pool.QueryRow(testContext(t),
		"SELECT count(*) FROM schema_migrations WHERE version = '0001_create_store'").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("migration recorded %d times", n)
	}
}

func TestPutGetKeepsWireTypes(t *testing.T) {
	s, pool := testStore(t)
	game := testGame(t, pool)
	ctx := testContext(t)

	values := map[string]any{
		"null":   nil,
		"int":    int64(-7),
		"uint":   uint64(7),
		"float":  math.Copysign(0, -1),
		"string": "héllo",
		"bytes":  []byte{0xca, 0xfe},
		"nested": map[string]any{"a": []any{true, uint64(1), "x"}},
	}
	for k, v := range values {
		if err := s.Put(ctx, game, k, v); err != nil {
			t.Fatalf("Put %s: %v", k, err)
		}
	}
	for k, want := range values {
		got, err := s.Get(ctx, game, k)
		if err != nil {
			t.Fatalf("Get %s: %v", k, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("Get %s = %#v, want %#v", k, got, want)
		}
	}
	got, _ := s.Get(ctx, game, "float")
	if f, ok := got.(float64); !ok || !math.Signbit(f) {
		t.Errorf("negative zero came back as %#v", got)
	}
}

func TestPutReplacesAndDeleteRemoves(t *testing.T) {
	s, pool := testStore(t)
	game := testGame(t, pool)
	ctx := testContext(t)

	if err := s.Put(ctx, game, "k", "one"); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, game, "k", "two"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(ctx, game, "k"); err != nil || got != "two" {
		t.Fatalf("Get = %v, %v; want two", got, err)
	}
	if ok, err := s.Delete(ctx, game, "k"); err != nil || !ok {
		t.Fatalf("Delete = %v, %v", ok, err)
	}
	if ok, err := s.Delete(ctx, game, "k"); err != nil || ok {
		t.Fatalf("second Delete = %v, %v", ok, err)
	}
	if _, err := s.Get(ctx, game, "k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after Delete: %v", err)
	}
}

func TestGamesHaveSeparateNamespaces(t *testing.T) {
	s, pool := testStore(t)
	a := testGame(t, pool)
	b := a[:len(a)-1] + "~"
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DELETE FROM game_values WHERE game = $1", b) })
	ctx := testContext(t)

	if err := s.Put(ctx, a, "score", int64(1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, b, "score", int64(2)); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get(ctx, a, "score"); got != int64(1) {
		t.Errorf("game a score = %v", got)
	}
	if got, _ := s.Get(ctx, b, "score"); got != int64(2) {
		t.Errorf("game b score = %v", got)
	}
}

func TestStoreRejectsInvalidArguments(t *testing.T) {
	s, pool := testStore(t)
	game := testGame(t, pool)
	ctx := testContext(t)

	cases := map[string]error{
		"empty game":   s.Put(ctx, "", "k", nil),
		"empty key":    s.Put(ctx, game, "", nil),
		"long key":     s.Put(ctx, game, string(make([]byte, MaxKeyLen+1)), nil),
		"bad value":    s.Put(ctx, game, "k", struct{}{}),
		"empty player": s.PutPlayer(ctx, Player{Name: "n"}),
		"no name":      s.PutPlayer(ctx, Player{ID: "p"}),
	}
	_, err := s.RecordMatch(ctx, Match{Game: game})
	cases["room 0"] = err
	for name, err := range cases {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestPlayers(t *testing.T) {
	s, pool := testStore(t)
	ctx := testContext(t)
	id := "test-" + runID + "-player"
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DELETE FROM players WHERE id = $1", id) })

	if _, err := s.GetPlayer(ctx, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetPlayer before PutPlayer: %v", err)
	}
	want := Player{ID: id, Name: "Ada", Data: map[string]any{"coins": int64(10)}}
	if err := s.PutPlayer(ctx, want); err != nil {
		t.Fatal(err)
	}
	want.Name, want.Data = "Ada L.", map[string]any{"coins": int64(25)}
	if err := s.PutPlayer(ctx, want); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetPlayer(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GetPlayer = %#v, want %#v", got, want)
	}
}

func TestMatchResults(t *testing.T) {
	s, pool := testStore(t)
	game := testGame(t, pool)
	ctx := testContext(t)

	ended := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	want := Match{
		Game: game, Room: 42, Players: []string{"p1", "p2"},
		Result: map[string]any{"winner": "p1"}, EndedAt: ended,
	}
	id, err := s.RecordMatch(ctx, want)
	if err != nil {
		t.Fatal(err)
	}
	if id == 0 {
		t.Fatal("RecordMatch returned ID 0")
	}
	got, err := s.GetMatch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	want.ID = id
	if !got.EndedAt.Equal(ended) {
		t.Errorf("EndedAt = %v, want %v", got.EndedAt, ended)
	}
	got.EndedAt = ended
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("GetMatch = %#v, want %#v", got, want)
	}

	before := time.Now().Add(-time.Minute)
	id2, err := s.RecordMatch(ctx, Match{Game: game, Room: 43})
	if err != nil {
		t.Fatal(err)
	}
	got, err = s.GetMatch(ctx, id2)
	if err != nil {
		t.Fatal(err)
	}
	if got.EndedAt.Before(before) || len(got.Players) != 0 || got.Result != nil {
		t.Fatalf("defaults: %#v", got)
	}
	if _, err := s.GetMatch(ctx, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetMatch(0): %v", err)
	}
}
