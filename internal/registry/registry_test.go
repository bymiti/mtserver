package registry

import (
	"context"
	"crypto/rand"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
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

	// The removal reaches the directory soon, and no refresh lists the
	// room again.
	r.Remove(id)
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, ok, err := dir.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("removed room still listed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond) // past several refreshes
	if _, ok, err := dir.Get(ctx, id); err != nil || ok {
		t.Fatalf("removed room listed again: %v, %v", ok, err)
	}

	// A change made as Run stops is still written.
	r.Add(Room{ID: 7, Game: "go", Version: "2", Location: "process:/h.sock"})
	stop()
	<-done
	if got, ok, err := dir.Get(ctx, 7); err != nil || !ok || got.Game != "go" {
		t.Fatalf("room added as Run stopped: %+v, %v, %v", got, ok, err)
	}
}

// TestDirectoryDoesNotBlock checks that recording rooms never waits on a
// room directory that does not answer.
func TestDirectoryDoesNotBlock(t *testing.T) {
	// A Redis address that accepts connections and never answers.
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	var mu sync.Mutex
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	rdb := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), MaxRetries: -1})
	defer func() {
		_ = rdb.Close()
		_ = ln.Close()
		<-acceptDone
		mu.Lock()
		for _, c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
	}()
	r := New(store.NewRoomDirectory(rdb, "gopherserver:test:"+rand.Text()+":registry:"), time.Minute,
		slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	start := time.Now()
	for id := uint64(1); id <= 20; id++ {
		r.Add(Room{ID: id, Game: "chess", Version: "1", Location: "process:/g.sock"})
		r.SetPlayers(id, 2)
		r.Remove(id)
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("recording 20 rooms took %v with the directory not answering", took)
	}
	stop()
	select {
	case <-done:
	case <-time.After(3 * directoryTimeout):
		t.Fatal("Run did not return within its final flush bound")
	}
}
