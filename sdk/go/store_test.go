//go:build !wasip1

package sdk

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/goforgames/gopherserver/internal/store"
	"github.com/goforgames/gopherserver/internal/storeapi"
	"github.com/goforgames/gopherserver/internal/unixsock"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// TestStore reads and writes through the store API of a real server.
func TestStore(t *testing.T) {
	url := os.Getenv("GOPHERSERVER_TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("GOPHERSERVER_TEST_POSTGRES_URL is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	pool, err := store.OpenPostgres(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	game := "test-" + rand.Text()[:12] + "-sdk"
	defer func() {
		for _, q := range []string{
			"DELETE FROM game_values WHERE game = $1",
			"DELETE FROM match_results WHERE game = $1",
		} {
			if _, err := pool.Exec(context.Background(), q, game); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}()

	// Unix socket paths are limited to about 100 bytes, so use a short
	// directory rather than t.TempDir.
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	sock := filepath.Join(dir, "store.sock")
	ln, err := unixsock.Listen(ctx, sock)
	if err != nil {
		t.Fatal(err)
	}
	srvCtx, stopSrv := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- storeapi.NewServer(store.New(pool), slog.New(slog.NewTextHandler(io.Discard, nil))).Serve(srvCtx, ln)
	}()
	defer func() {
		stopSrv()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	}()

	s := newSocketStore(game, sock)
	defer s.close()
	if _, err := s.Get(ctx, "score"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get of a missing key: %v, want ErrNotFound", err)
	}
	value := map[string]any{"best": uint64(12), "names": []any{"ada"}}
	if err := s.Put(ctx, "score", value); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Get(ctx, "score"); err != nil || !reflect.DeepEqual(got, value) {
		t.Fatalf("Get = %v, %v; want %v", got, err, value)
	}
	if deleted, err := s.Delete(ctx, "score"); err != nil || !deleted {
		t.Fatalf("Delete = %v, %v", deleted, err)
	}
	if deleted, err := s.Delete(ctx, "score"); err != nil || deleted {
		t.Fatalf("second Delete = %v, %v", deleted, err)
	}
	id, err := s.RecordMatch(ctx, 5, []string{"ada", "bob"}, map[string]any{"winner": "ada"})
	if err != nil || id == 0 {
		t.Fatalf("RecordMatch = %d, %v", id, err)
	}
	if err := s.Put(ctx, "", 1); err == nil {
		t.Fatal("Put accepted an empty key")
	}

	if _, err := newSocketStore(game, "").Get(ctx, "x"); !errors.Is(err, ErrNoStore) {
		t.Fatalf("Get without a store socket: %v, want ErrNoStore", err)
	}

	// A call that times out leaves the shared connection to the calls
	// still waiting on it: with the "held" row locked, a write to it times
	// out, a read queued behind it still gets its answer once the lock
	// goes, and the timed-out write commits all the same.
	if err := s.Put(ctx, "held", uint64(1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, "free", uint64(2)); err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, "SELECT 1 FROM game_values WHERE game = $1 AND key = 'held' FOR UPDATE", game); err != nil {
		t.Fatal(err)
	}
	ss := s.caller.(*socketStore)
	conn := ss.conn
	short, cancelShort := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelShort()
	putDone := make(chan error, 1)
	go func() { putDone <- s.Put(short, "held", uint64(3)) }()
	time.Sleep(50 * time.Millisecond) // the write is on the wire first
	type result struct {
		v   any
		err error
	}
	getDone := make(chan result, 1)
	go func() {
		v, err := s.Get(ctx, "free")
		getDone <- result{v, err}
	}()
	if err := <-putDone; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Put on a locked row: %v, want a deadline error", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if r := <-getDone; r.err != nil || r.v != uint64(2) {
		t.Fatalf("Get behind a timed-out call = %v, %v; want 2", r.v, r.err)
	}
	if got, err := s.Get(ctx, "held"); err != nil || got != uint64(3) {
		t.Fatalf("the timed-out write: Get = %v, %v; want 3", got, err)
	}
	if ss.conn != conn {
		t.Fatal("a timed-out call replaced the store connection")
	}
	conn.pmu.Lock()
	pending := len(conn.pending)
	conn.pmu.Unlock()
	if pending != 0 {
		t.Fatalf("%d calls still pending after every answer came", pending)
	}
}
