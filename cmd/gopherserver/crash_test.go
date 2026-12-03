package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/store"
	"github.com/goforgames/gopherserver/internal/storeapi"
)

// lockedBuffer collects a process's output while it runs.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// buildServer builds the gopherserver binary into dir.
func buildServer(t *testing.T, dir string) string {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("go tool: %v", err)
	}
	bin := filepath.Join(dir, "gopherserver")
	cmd := exec.CommandContext(t.Context(), goTool, "build", "-o", bin, ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// serverProcess is the gopherserver binary running as a child process.
type serverProcess struct {
	cmd  *exec.Cmd
	out  *lockedBuffer
	done chan struct{} // closed once the process has exited and been reaped
	err  error         // Wait's result, set before done is closed
}

// startServer runs bin with the test stores and the store socket at sock,
// and waits until the store API answers. The process is killed when the
// test ends if it is still running.
func startServer(t *testing.T, bin, sock, pgURL, redisURL string) *serverProcess {
	t.Helper()
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "GOPHERSERVER_") {
			env = append(env, kv)
		}
	}
	env = append(env,
		envPostgresURL+"="+pgURL,
		envRedisURL+"="+redisURL,
		envTCPAddr+"=127.0.0.1:0",
		envWSAddr+"=127.0.0.1:0",
		envUDPAddr+"=127.0.0.1:0",
		envStoreSocket+"="+sock,
	)
	p := &serverProcess{out: &lockedBuffer{}, done: make(chan struct{})}
	p.cmd = exec.CommandContext(context.Background(), bin) // stopped by the test, by signal
	p.cmd.Env = env
	p.cmd.Stdout = p.out
	p.cmd.Stderr = p.out
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		<-p.done
	})

	deadline := time.Now().Add(20 * time.Second)
	for {
		select {
		case <-p.done:
			t.Fatalf("server exited during start: %v\n%s", p.err, p.out)
		default:
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		c, err := storeapi.Dial(ctx, sock)
		cancel()
		if err == nil {
			_ = c.Close()
			return p
		}
		if time.Now().After(deadline) {
			t.Fatalf("store API did not come up: %v\n%s", err, p.out)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// kill sends SIGKILL and checks that the process died of it.
func (p *serverProcess) kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill: %v", err)
	}
	<-p.done
	ws, ok := p.cmd.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("server did not die of SIGKILL: %v\n%s", p.cmd.ProcessState, p.out)
	}
}

// stop sends SIGTERM and checks that the process exits cleanly.
func (p *serverProcess) stop(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	select {
	case <-p.done:
	case <-time.After(20 * time.Second):
		t.Fatalf("server did not stop on SIGTERM\n%s", p.out)
	}
	if p.err != nil {
		t.Fatalf("server exited with %v\n%s", p.err, p.out)
	}
}

// TestStoreWriteSurvivesKill runs the real binary, kills it with SIGKILL
// the moment its store API has answered a batch of writes, restarts it and
// reads every write back through the new process.
func TestStoreWriteSurvivesKill(t *testing.T) {
	pgURL := os.Getenv("GOPHERSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("GOPHERSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("GOPHERSERVER_TEST_POSTGRES_URL and GOPHERSERVER_TEST_REDIS_URL must both be set")
	}
	// Unix socket paths are limited to about 100 bytes, so use a short
	// directory rather than t.TempDir.
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	bin := buildServer(t, dir)
	sock := filepath.Join(dir, "store.sock")

	game := "test-" + rand.Text()[:12] + "-crash"
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		pool, err := store.OpenPostgres(ctx, pgURL)
		if err != nil {
			t.Errorf("cleanup: %v", err)
			return
		}
		defer pool.Close()
		for _, q := range []string{
			"DELETE FROM game_values WHERE game = $1",
			"DELETE FROM match_results WHERE game = $1",
			"DELETE FROM players WHERE id = $1",
		} {
			if _, err := pool.Exec(ctx, q, game); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	})

	const writes = 50
	value := func(i int) any { return map[string]any{"n": int64(i), "tag": fmt.Sprintf("w%d", i)} }
	player := map[string]any{"id": game, "name": "Ada", "data": map[string]any{"coins": uint64(42)}}
	match := map[string]any{
		"game": game, "room": uint64(7), "players": []any{game},
		"result": map[string]any{"winner": game}, "ended_at": int64(1764756000000),
	}

	first := startServer(t, bin, sock, pgURL, redisURL)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c, err := storeapi.Dial(ctx, sock)
	if err != nil {
		t.Fatal(err)
	}
	for i := range writes {
		body := map[string]any{"game": game, "key": fmt.Sprintf("k%d", i), "value": value(i)}
		if _, err := c.Call(ctx, storeapi.CallPut, body); err != nil {
			t.Fatalf("store.put %d: %v", i, err)
		}
	}
	if _, err := c.Call(ctx, storeapi.CallPutPlayer, player); err != nil {
		t.Fatalf("player.put: %v", err)
	}
	got, err := c.Call(ctx, storeapi.CallPutMatch, match)
	if err != nil {
		t.Fatalf("match.put: %v", err)
	}
	// Kill the server the moment the last write has been answered.
	first.kill(t)
	_ = c.Close()

	matchID := got.(map[string]any)["id"]
	match["id"] = matchID

	// The restart also has to clear the socket file the killed server left.
	second := startServer(t, bin, sock, pgURL, redisURL)
	c, err = storeapi.Dial(ctx, sock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	for i := range writes {
		got, err := c.Call(ctx, storeapi.CallGet, map[string]any{"game": game, "key": fmt.Sprintf("k%d", i)})
		if err != nil {
			t.Fatalf("store.get %d after kill: %v", i, err)
		}
		if want := map[string]any{"value": value(i)}; !reflect.DeepEqual(got, want) {
			t.Fatalf("store.get %d after kill = %#v, want %#v", i, got, want)
		}
	}
	if got, err := c.Call(ctx, storeapi.CallGetPlayer, map[string]any{"id": game}); err != nil || !reflect.DeepEqual(got, player) {
		t.Fatalf("player.get after kill = %#v, %v", got, err)
	}
	if got, err := c.Call(ctx, storeapi.CallGetMatch, map[string]any{"id": matchID}); err != nil || !reflect.DeepEqual(got, match) {
		t.Fatalf("match.get after kill = %#v, %v", got, err)
	}
	second.stop(t)
	if !strings.Contains(second.out.String(), "gopherserver stopped") {
		t.Fatalf("no clean stop logged:\n%s", second.out)
	}
	if _, err := os.Lstat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("socket left after a clean stop: %v", err)
	}
}
