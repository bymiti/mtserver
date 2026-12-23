package storeapi

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/store"
	"github.com/bymiti/mtserver/internal/transport"
	"github.com/bymiti/mtserver/internal/unixsock"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// runID sets this run's rows apart from other runs on the same database.
var runID = rand.Text()[:12]

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// socketPath returns a socket path in a new short temporary directory, as
// Unix socket paths are limited to about 100 bytes.
func socketPath(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "store.sock")
}

// newTestServer returns a server on the test database and a game name
// unique to the test, whose rows are deleted at the end.
func newTestServer(t *testing.T) (srv *Server, game string) {
	t.Helper()
	url := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL is not set")
	}
	pool, err := store.OpenPostgres(testContext(t), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if err := store.Migrate(testContext(t), pool); err != nil {
		t.Fatal(err)
	}
	game = "test-" + runID + "-storeapi"
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, "DELETE FROM game_values WHERE game = $1", game)
		_, _ = pool.Exec(ctx, "DELETE FROM match_results WHERE game = $1", game)
		_, _ = pool.Exec(ctx, "DELETE FROM players WHERE id = $1", game)
	})
	return NewServer(store.New(pool), slog.New(slog.NewTextHandler(io.Discard, nil))), game
}

// startServer serves the store API on a fresh socket and returns its path
// and a game name unique to the test, whose rows are deleted at the end.
func startServer(t *testing.T) (path, game string) {
	t.Helper()
	return startServerOn(t, func(ln net.Listener) net.Listener { return ln })
}

// startServerOn is startServer with the listener passed through wrap.
func startServerOn(t *testing.T, wrap func(net.Listener) net.Listener) (path, game string) {
	t.Helper()
	srv, game := newTestServer(t)
	path = socketPath(t)
	ln, err := unixsock.Listen(testContext(t), path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, wrap(ln)) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	return path, game
}

func dial(t *testing.T, path string) *Client {
	t.Helper()
	c, err := Dial(testContext(t), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// failingListener fails its first accepts for want of file descriptors.
type failingListener struct {
	net.Listener
	failures atomic.Int32
}

func (l *failingListener) Accept() (net.Conn, error) {
	if l.failures.Add(-1) >= 0 {
		return nil, &net.OpError{Op: "accept", Net: "unix", Err: syscall.EMFILE}
	}
	return l.Listener.Accept()
}

// TestAcceptErrorsKeepServing runs out of file descriptors twice; the
// server keeps serving the socket.
func TestAcceptErrorsKeepServing(t *testing.T) {
	path, game := startServerOn(t, func(ln net.Listener) net.Listener {
		l := &failingListener{Listener: ln}
		l.failures.Store(2)
		return l
	})
	c := dial(t, path)
	if _, err := c.Call(testContext(t), CallPut, map[string]any{"game": game, "key": "k", "value": "v"}); err != nil {
		t.Fatalf("put after failed accepts: %v", err)
	}
}

// brokenListener fails every accept until it is closed.
type brokenListener struct {
	net.Listener
	closed atomic.Bool
}

func (l *brokenListener) Accept() (net.Conn, error) {
	return nil, &net.OpError{Op: "accept", Net: "unix", Err: syscall.EMFILE}
}

func (l *brokenListener) Close() error {
	l.closed.Store(true)
	return l.Listener.Close()
}

// TestStopWhileAcceptsFail stops the server while it waits to accept again.
// It has closed the listener by the time it returns, as after any stop.
func TestStopWhileAcceptsFail(t *testing.T) {
	for range 50 {
		var lc net.ListenConfig
		ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		broken := &brokenListener{Listener: ln}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- NewServer(nil, slog.New(slog.DiscardHandler)).Serve(ctx, broken) }()
		time.Sleep(2 * time.Millisecond) // the server is in its first wait
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if !broken.closed.Load() {
			t.Fatal("Serve returned with its listener open")
		}
	}
}

func TestCalls(t *testing.T) {
	path, game := startServer(t)
	c := dial(t, path)
	ctx := testContext(t)

	call := func(name string, body map[string]any) any {
		t.Helper()
		got, err := c.Call(ctx, name, body)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return got
	}

	value := map[string]any{"hp": int64(9), "tags": []any{"a", []byte{1}}}
	if got := call(CallPut, map[string]any{"game": game, "key": "k", "value": value}); got != nil {
		t.Fatalf("put replied %#v", got)
	}
	if got := call(CallGet, map[string]any{"game": game, "key": "k"}); !reflect.DeepEqual(got, map[string]any{"value": value}) {
		t.Fatalf("get replied %#v", got)
	}
	if got := call(CallDelete, map[string]any{"game": game, "key": "k"}); !reflect.DeepEqual(got, map[string]any{"deleted": true}) {
		t.Fatalf("delete replied %#v", got)
	}

	player := map[string]any{"id": game, "name": "Ada", "data": map[string]any{"coins": uint64(3)}}
	call(CallPutPlayer, player)
	if got := call(CallGetPlayer, map[string]any{"id": game}); !reflect.DeepEqual(got, player) {
		t.Fatalf("player.get replied %#v", got)
	}

	match := map[string]any{
		"game": game, "room": uint64(5), "players": []any{"p1", "p2"},
		"result": map[string]any{"winner": "p2"}, "ended_at": int64(1764756000000),
	}
	got := call(CallPutMatch, match).(map[string]any)
	id, ok := got["id"].(uint64)
	if !ok || id == 0 {
		t.Fatalf("match.put replied %#v", got)
	}
	match["id"] = id
	if got := call(CallGetMatch, map[string]any{"id": id}); !reflect.DeepEqual(got, match) {
		t.Fatalf("match.get replied %#v, want %#v", got, match)
	}
}

func TestCallErrors(t *testing.T) {
	path, game := startServer(t)
	c := dial(t, path)
	ctx := testContext(t)

	cases := []struct {
		name string
		body any
		code protocol.Code
	}{
		{"no.such.call", map[string]any{}, protocol.CodeNotFound},
		{CallGet, "not a map", protocol.CodeBadRequest},
		{CallGet, map[string]any{"game": game}, protocol.CodeBadRequest},
		{CallGet, map[string]any{"game": game, "key": uint64(1)}, protocol.CodeBadRequest},
		{CallGet, map[string]any{"game": game, "key": "missing"}, protocol.CodeNotFound},
		{CallPut, map[string]any{"game": "", "key": "k"}, protocol.CodeBadRequest},
		{CallPutMatch, map[string]any{"game": game, "room": uint64(1), "players": []any{uint64(1)}}, protocol.CodeBadRequest},
		{CallGetMatch, map[string]any{"id": uint64(1 << 63)}, protocol.CodeNotFound},
	}
	for _, tc := range cases {
		_, err := c.Call(ctx, tc.name, tc.body)
		var e protocol.ErrorBody
		if !errors.As(err, &e) || e.Code != tc.code {
			t.Errorf("%s %v: err = %v, want code %s", tc.name, tc.body, err, tc.code)
		}
	}
	// The connection stays usable after errors.
	if _, err := c.Call(ctx, CallPut, map[string]any{"game": game, "key": "k", "value": nil}); err != nil {
		t.Fatalf("put after errors: %v", err)
	}
}

// TestInProcessCall answers requests without a socket, with the same
// replies and error codes as over one.
func TestInProcessCall(t *testing.T) {
	srv, game := newTestServer(t)
	ctx := testContext(t)
	if _, err := srv.Call(ctx, CallPut, map[string]any{"game": game, "key": "k", "value": "v"}); err != nil {
		t.Fatalf("put: %v", err)
	}
	got, err := srv.Call(ctx, CallGet, map[string]any{"game": game, "key": "k"})
	if err != nil || !reflect.DeepEqual(got, map[string]any{"value": "v"}) {
		t.Fatalf("get = %#v, %v", got, err)
	}
	for _, tc := range []struct {
		name string
		body any
		code protocol.Code
	}{
		{CallGet, map[string]any{"game": game, "key": "missing"}, protocol.CodeNotFound},
		{CallGet, "not a map", protocol.CodeBadRequest},
		{"no.such.call", map[string]any{}, protocol.CodeNotFound},
	} {
		var e protocol.ErrorBody
		if _, err := srv.Call(ctx, tc.name, tc.body); !errors.As(err, &e) || e.Code != tc.code {
			t.Errorf("%s %v: err = %v, want code %s", tc.name, tc.body, err, tc.code)
		}
	}
}

func TestNonRequestEndsTheConnection(t *testing.T) {
	path, _ := startServer(t)
	ctx := testContext(t)
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		t.Fatal(err)
	}
	conn := transport.NewStream(nc)
	defer func() { _ = conn.Close() }()

	out, err := (&protocol.Message{Kind: protocol.KindMessage, ID: 1, Name: "x"}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(ctx, out); err != nil {
		t.Fatal(err)
	}
	payload, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m, err := protocol.Unmarshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if e, err := protocol.ParseError(m); err != nil || e.Code != protocol.CodeProtocolViolation {
		t.Fatalf("answer = %+v, %v", m, err)
	}
	if _, err := conn.Read(ctx); err == nil {
		t.Fatal("connection still open")
	}
}
