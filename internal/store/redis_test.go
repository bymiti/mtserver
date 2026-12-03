package store

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// testRedis returns a client on the test Redis and a key prefix unique to
// this run and test, whose keys are deleted when the test ends; it skips
// the test when Redis is not configured.
func testRedis(t *testing.T) (*redis.Client, string) {
	t.Helper()
	rdb, err := OpenRedis(testContext(t), envOrSkip(t, "GOPHERSERVER_TEST_REDIS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	prefix := "gopherserver:test:" + runID + ":" + t.Name() + ":"
	t.Cleanup(func() {
		ctx := context.Background()
		keys, _ := rdb.Keys(ctx, prefix+"*").Result()
		if len(keys) > 0 {
			rdb.Del(ctx, keys...)
		}
		_ = rdb.Close()
	})
	return rdb, prefix
}

func TestPresence(t *testing.T) {
	rdb, prefix := testRedis(t)
	p := NewPresence(rdb, prefix)
	ctx := testContext(t)

	if _, ok, err := p.Session(ctx, "ada"); err != nil || ok {
		t.Fatalf("Session before SetOnline = %v, %v", ok, err)
	}
	if err := p.SetOnline(ctx, "ada", "s1", time.Minute); err != nil {
		t.Fatal(err)
	}
	if s, ok, err := p.Session(ctx, "ada"); err != nil || !ok || s != "s1" {
		t.Fatalf("Session = %q, %v, %v", s, ok, err)
	}

	// A newer session takes over; the old one can neither refresh nor
	// clear it.
	if err := p.SetOnline(ctx, "ada", "s2", time.Minute); err != nil {
		t.Fatal(err)
	}
	if ok, err := p.Touch(ctx, "ada", "s1", time.Hour); err != nil || ok {
		t.Fatalf("Touch with old session = %v, %v", ok, err)
	}
	if ok, err := p.SetOffline(ctx, "ada", "s1"); err != nil || ok {
		t.Fatalf("SetOffline with old session = %v, %v", ok, err)
	}
	if s, _, _ := p.Session(ctx, "ada"); s != "s2" {
		t.Fatalf("Session = %q, want s2", s)
	}

	if ok, err := p.Touch(ctx, "ada", "s2", time.Hour); err != nil || !ok {
		t.Fatalf("Touch = %v, %v", ok, err)
	}
	if ttl := rdb.PTTL(ctx, prefix+"ada").Val(); ttl < 59*time.Minute {
		t.Fatalf("TTL after Touch = %v", ttl)
	}
	if ok, err := p.SetOffline(ctx, "ada", "s2"); err != nil || !ok {
		t.Fatalf("SetOffline = %v, %v", ok, err)
	}
	if _, ok, _ := p.Session(ctx, "ada"); ok {
		t.Fatal("player still online after SetOffline")
	}
}

func TestPresenceExpires(t *testing.T) {
	rdb, prefix := testRedis(t)
	p := NewPresence(rdb, prefix)
	ctx := testContext(t)

	if err := p.SetOnline(ctx, "bob", "s1", 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	if _, ok, err := p.Session(ctx, "bob"); err != nil || ok {
		t.Fatalf("Session after expiry = %v, %v", ok, err)
	}
}

func TestRoomDirectory(t *testing.T) {
	rdb, prefix := testRedis(t)
	d := NewRoomDirectory(rdb, prefix)
	ctx := testContext(t)

	rooms := []Room{
		{ID: 3, Game: "chess", Version: "1.0.0", Location: "process", Players: 2},
		{ID: 1, Game: "chess", Version: "1.1.0", Location: "wasm", Players: 1},
		{ID: 2, Game: "go", Version: "2", Location: "process"},
	}
	for _, r := range rooms {
		if err := d.Put(ctx, r, time.Minute); err != nil {
			t.Fatalf("Put %d: %v", r.ID, err)
		}
	}
	got, err := d.List(ctx, "chess")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != rooms[1] || got[1] != rooms[0] {
		t.Fatalf("List chess = %+v", got)
	}
	if r, ok, err := d.Get(ctx, 2); err != nil || !ok || r != rooms[2] {
		t.Fatalf("Get 2 = %+v, %v, %v", r, ok, err)
	}

	// Moving a room to another game moves it out of the old game's list.
	moved := Room{ID: 3, Game: "go", Version: "2", Location: "process", Players: 4}
	if err := d.Put(ctx, moved, time.Minute); err != nil {
		t.Fatal(err)
	}
	if got, _ := d.List(ctx, "chess"); len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("List chess after move = %+v", got)
	}
	if got, _ := d.List(ctx, "go"); len(got) != 2 || got[1] != moved {
		t.Fatalf("List go after move = %+v", got)
	}

	if ok, err := d.Remove(ctx, 1); err != nil || !ok {
		t.Fatalf("Remove = %v, %v", ok, err)
	}
	if ok, err := d.Remove(ctx, 1); err != nil || ok {
		t.Fatalf("second Remove = %v, %v", ok, err)
	}
	if _, ok, _ := d.Get(ctx, 1); ok {
		t.Fatal("removed room still found")
	}
	if got, _ := d.List(ctx, "chess"); len(got) != 0 {
		t.Fatalf("List chess after Remove = %+v", got)
	}
	if n := rdb.Exists(ctx, prefix+"game:chess").Val(); n != 0 {
		t.Fatal("empty game index left behind")
	}
}

func TestRoomDirectoryDropsExpiredRooms(t *testing.T) {
	rdb, prefix := testRedis(t)
	d := NewRoomDirectory(rdb, prefix)
	ctx := testContext(t)

	if err := d.Put(ctx, Room{ID: 1, Game: "chess"}, 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := d.Put(ctx, Room{ID: 2, Game: "chess"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	time.Sleep(150 * time.Millisecond)
	got, err := d.List(ctx, "chess")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != 2 {
		t.Fatalf("List = %+v, want only room 2", got)
	}
	if n := rdb.ZCard(ctx, prefix+"game:chess").Val(); n != 1 {
		t.Fatalf("index holds %d IDs, want 1 after pruning", n)
	}
	if _, ok, _ := d.Get(ctx, 1); ok {
		t.Fatal("expired room still found")
	}
}

func TestRoomDirectoryRejectsInvalidEntries(t *testing.T) {
	rdb, prefix := testRedis(t)
	d := NewRoomDirectory(rdb, prefix)
	ctx := testContext(t)
	for name, err := range map[string]error{
		"room 0":  d.Put(ctx, Room{Game: "chess"}, time.Minute),
		"no game": d.Put(ctx, Room{ID: 1}, time.Minute),
		"no ttl":  d.Put(ctx, Room{ID: 1, Game: "chess"}, 0),
	} {
		if err == nil {
			t.Errorf("%s: Put accepted it", name)
		}
	}
}

func TestRoomDirectoryNewID(t *testing.T) {
	rdb, prefix := testRedis(t)
	d := NewRoomDirectory(rdb, prefix)
	ctx := testContext(t)
	for want := uint64(1); want <= 3; want++ {
		id, err := d.NewID(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if id != want {
			t.Fatalf("NewID = %d, want %d", id, want)
		}
	}
}
