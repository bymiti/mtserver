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

	s := newStore(game, sock)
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

	if _, err := newStore(game, "").Get(ctx, "x"); !errors.Is(err, ErrNoStore) {
		t.Fatalf("Get without a store socket: %v, want ErrNoStore", err)
	}
}
