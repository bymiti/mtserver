package registry

import (
	"context"
	"crypto/rand"
	"os"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/goforgames/gopherserver/internal/store"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestInMemory(t *testing.T) {
	r := New(nil, 0, nil)
	ctx := t.Context()
	for want := uint64(1); want <= 2; want++ {
		if id, err := r.NewID(ctx); err != nil || id != want {
			t.Fatalf("NewID = %d, %v; want %d", id, err, want)
		}
	}
	r.Add(Room{ID: 2, Game: "chess", Version: "1", Location: "process:/g.sock"})
	r.Add(Room{ID: 1, Game: "go", Version: "2", Location: "process:/h.sock"})
	r.SetPlayers(2, 3)
	r.SetPlayers(9, 1) // unknown rooms stay unknown
	if got, ok := r.Get(2); !ok || got.Players != 3 {
		t.Fatalf("Get(2) = %+v, %v", got, ok)
	}
	if _, ok := r.Get(9); ok {
		t.Fatal("an unknown room appeared")
	}
	rooms := r.Rooms()
	if len(rooms) != 2 || rooms[0].ID != 1 || rooms[1].ID != 2 {
		t.Fatalf("Rooms() = %+v", rooms)
	}
	r.Remove(2)
	if _, ok := r.Get(2); ok {
		t.Fatal("a removed room is still there")
	}
	r.Run(ctx) // returns at once without a directory
}

// TestDirectory checks that rooms are listed in the Redis room directory,
// refreshed before they expire, and removed.
func TestDirectory(t *testing.T) {
	url := os.Getenv("GOPHERSERVER_TEST_REDIS_URL")
	if url == "" {
		t.Skip("GOPHERSERVER_TEST_REDIS_URL is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	rdb, err := store.OpenRedis(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	prefix := "gopherserver:test:" + rand.Text() + ":registry:"
	t.Cleanup(func() {
		keys, _ := rdb.Keys(context.Background(), prefix+"*").Result()
		if len(keys) > 0 {
			rdb.Del(context.Background(), keys...)
		}
		_ = rdb.Close()
	})
	dir := store.NewRoomDirectory(rdb, prefix)
	r := New(dir, 300*time.Millisecond, nil)

	id, err := r.NewID(ctx)
	if err != nil || id != 1 {
		t.Fatalf("NewID = %d, %v", id, err)
	}
	r.Add(Room{ID: id, Game: "chess", Version: "1.2", Location: "process:/g.sock"})
	r.SetPlayers(id, 2)

	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		r.Run(runCtx)
		close(done)
	}()
	time.Sleep(time.Second) // past several lifetimes of an entry nobody refreshes
	got, ok, err := dir.Get(ctx, id)
	want := Room{ID: id, Game: "chess", Version: "1.2", Location: "process:/g.sock", Players: 2}
	if err != nil || !ok || got != want {
		t.Fatalf("directory has %+v, %v, %v; want %+v", got, ok, err, want)
	}

	r.Remove(id)
	if _, ok, err := dir.Get(ctx, id); err != nil || ok {
		t.Fatalf("removed room still listed: %v, %v", ok, err)
	}
	stop()
	<-done
}
