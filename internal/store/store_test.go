package store

import (
	"context"
	"os"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// envOrSkip returns the value of key, or skips the test when it is unset.
func envOrSkip(t *testing.T, key string) string {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		t.Skipf("%s is not set", key)
	}
	return v
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestOpenPostgres(t *testing.T) {
	url := envOrSkip(t, "GOPHERSERVER_TEST_POSTGRES_URL")
	ctx := testContext(t)

	pool, err := OpenPostgres(ctx, url)
	if err != nil {
		t.Fatalf("OpenPostgres: %v", err)
	}
	t.Cleanup(pool.Close)

	var got int
	if err := pool.QueryRow(ctx, "SELECT 1").Scan(&got); err != nil {
		t.Fatalf("query: %v", err)
	}
	if got != 1 {
		t.Fatalf("SELECT 1 returned %d", got)
	}
}

func TestOpenRedis(t *testing.T) {
	url := envOrSkip(t, "GOPHERSERVER_TEST_REDIS_URL")
	ctx := testContext(t)

	client, err := OpenRedis(ctx, url)
	if err != nil {
		t.Fatalf("OpenRedis: %v", err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close: %v", err)
		}
	})

	key := "gopherserver:test:" + t.Name()
	if err := client.Set(ctx, key, "ok", time.Minute).Err(); err != nil {
		t.Fatalf("set: %v", err)
	}
	t.Cleanup(func() { client.Del(context.Background(), key) })
	got, err := client.Get(ctx, key).Result()
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got != "ok" {
		t.Fatalf("get returned %q", got)
	}
}

func TestOpenPostgresRejectsBadURL(t *testing.T) {
	if _, err := OpenPostgres(testContext(t), "not a url ::"); err == nil {
		t.Fatal("OpenPostgres accepted an invalid URL")
	}
}

func TestOpenRedisRejectsBadURL(t *testing.T) {
	if _, err := OpenRedis(testContext(t), "http://localhost:6379"); err == nil {
		t.Fatal("OpenRedis accepted a non-Redis URL")
	}
}

func TestOpenFailsWhenUnreachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	// Port 1 on loopback is reserved and has no listener.
	if pool, err := OpenPostgres(ctx, "postgres://u:p@127.0.0.1:1/db?connect_timeout=1"); err == nil {
		pool.Close()
		t.Error("OpenPostgres succeeded without a server")
	}
	if client, err := OpenRedis(ctx, "redis://127.0.0.1:1/0"); err == nil {
		_ = client.Close()
		t.Error("OpenRedis succeeded without a server")
	}
}
