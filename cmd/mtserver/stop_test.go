package main

import (
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/storeapi"
	"github.com/bymiti/mtserver/internal/testclient"
)

// testCore is a core that run runs inside the test.
type testCore struct {
	ready chan listening // each time it starts serving
	done  chan error
	stop  context.CancelFunc
}

// startCore runs a core on free ports with extra added to its environment,
// and returns it with where it serves. The core stops when the test ends.
func startCore(t *testing.T, extra map[string]string) (*testCore, listening) {
	t.Helper()
	env := map[string]string{
		envPostgresURL: os.Getenv("MTSERVER_TEST_POSTGRES_URL"),
		envRedisURL:    os.Getenv("MTSERVER_TEST_REDIS_URL"),
		envTCPAddr:     "127.0.0.1:0",
		envWSAddr:      "127.0.0.1:0",
		envUDPAddr:     "127.0.0.1:0",
	}
	if env[envPostgresURL] == "" || env[envRedisURL] == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	for k, v := range extra {
		env[k] = v
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &testCore{ready: make(chan listening, 4), done: make(chan error, 1), stop: cancel}
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		c.done <- run(ctx, envMap(env), slog.New(slog.NewTextHandler(io.Discard, nil)), func(l listening) { c.ready <- l })
	}()
	t.Cleanup(func() {
		cancel()
		<-returned
	})
	return c, c.serving(t)
}

// serving waits until the core serves.
func (c *testCore) serving(t *testing.T) listening {
	t.Helper()
	select {
	case l := <-c.ready:
		return l
	case err := <-c.done:
		t.Fatalf("run: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("the core does not serve")
	}
	return listening{}
}

// returned waits until the core has stopped without an error.
func (c *testCore) returned(t *testing.T) {
	t.Helper()
	select {
	case err := <-c.done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the core does not return")
	}
}

// TestRestartTellsPlayersTheirRoomsClosed restarts the server without a
// handover while two players are in a room, one of them away. Both resume
// their sessions on the new core, and both hear that the room closed: the
// one who was connected before the bye, the other after the resume.
func TestRestartTellsPlayersTheirRoomsClosed(t *testing.T) {
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	env := map[string]string{
		envStoreSocket: filepath.Join(dir, "store.sock"),
		envGames:       "1:tictactoe:spawn:" + buildTicTacToe(t, dir),
	}
	first, addrs := startCore(t, env)
	ada, bob := connectPlayer(t, testclient.TCP(addrs.tcp)), connectPlayer(t, testclient.TCP(addrs.tcp))
	room := startMatch(t, spawnedGame, ada, bob)
	wantClosed := func(p *ticTacToePlayer) {
		t.Helper()
		m, err := p.c.NextSession(testContext(t))
		if err != nil {
			t.Fatalf("waiting for room.closed: %v", err)
		}
		body, _ := m.Body.(map[string]any)
		if m.Name != "room.closed" || m.Target != room || body["reason"] != "shutdown" {
			t.Fatalf("got %s %q from %v with %v, want room.closed with shutdown", m.Kind, m.Name, m.Target, m.Body)
		}
	}
	if err := bob.c.Drop(); err != nil {
		t.Fatal(err)
	}
	first.stop()
	wantClosed(ada)
	ada.expectBye()
	first.returned(t)

	_, addrs = startCore(t, env)
	for _, p := range []*ticTacToePlayer{ada, bob} {
		if _, err := p.c.ResumeOn(testContext(t), testclient.TCP(addrs.tcp)); err != nil {
			t.Fatalf("resume: %v", err)
		}
	}
	wantClosed(bob)
}

// TestStoreDialDuringAHandover connects to the store socket while a core
// hands over, as a game does that makes its first store call just then. The
// connection waits for the core that serves next. It must not keep the old
// core from exiting, nor from serving again when the next core fails.
func TestStoreDialDuringAHandover(t *testing.T) {
	storeCall := func(t *testing.T, c *storeapi.Client) {
		t.Helper()
		if _, err := c.Call(testContext(t), storeapi.CallDelete, map[string]any{"game": "handover-test", "key": "none"}); err != nil {
			t.Fatalf("store call: %v", err)
		}
	}
	// begin starts a core and takes the part of the next one up to where
	// it has read the handover, with a store connection made meanwhile.
	begin := func(t *testing.T) (old *testCore, conn *net.UnixConn, payload []byte, files []*os.File, sc *storeapi.Client) {
		t.Helper()
		dir, err := os.MkdirTemp("", "gs")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		storeSock, handoverSock := filepath.Join(dir, "store.sock"), filepath.Join(dir, "handover.sock")
		old, _ = startCore(t, map[string]string{envStoreSocket: storeSock, envHandoverSocket: handoverSock})
		var d net.Dialer
		nc, err := d.DialContext(testContext(t), "unix", handoverSock)
		if err != nil {
			t.Fatal(err)
		}
		conn = nc.(*net.UnixConn)
		t.Cleanup(func() { _ = conn.Close() })
		if _, err := conn.Write([]byte{handoverFormat}); err != nil {
			t.Fatal(err)
		}
		head, oob := make([]byte, 9), make([]byte, syscall.CmsgSpace(8*4))
		n, oobn, _, _, err := conn.ReadMsgUnix(head, oob)
		if err != nil || n != len(head) {
			t.Fatalf("read %d bytes: %v", n, err)
		}
		if files, err = parseRights(oob[:oobn]); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeFiles(files) })
		payload = make([]byte, binary.BigEndian.Uint64(head[1:]))
		if _, err := io.ReadFull(conn, payload); err != nil {
			t.Fatal(err)
		}
		if sc, err = storeapi.Dial(testContext(t), storeSock); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = sc.Close() })
		return old, conn, payload, files, sc
	}

	t.Run("the next core serves", func(t *testing.T) {
		old, conn, payload, files, _ := begin(t)
		in, err := parseHandover(payload, files)
		if err != nil {
			t.Fatal(err)
		}
		defer in.socks.release()
		if err := confirmHandover(testContext(t), conn); err != nil {
			t.Fatal(err)
		}
		old.returned(t)
		// The store connection waits in the socket's queue for this core.
		if err := in.socks.store.(*net.UnixListener).SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
			t.Fatal(err)
		}
		c, err := in.socks.store.Accept()
		if err != nil {
			t.Fatalf("the old core took the store connection: %v", err)
		}
		_ = c.Close()
	})

	t.Run("the next core fails", func(t *testing.T) {
		old, conn, _, files, sc := begin(t)
		closeFiles(files)
		_ = conn.Close()
		old.serving(t)
		storeCall(t, sc)
	})
}

// TestHandoverKeepsSocketsNonblocking checks that reading a socket's
// descriptor leaves the socket as it was. A socket that blocks holds up the
// goroutine that accepts on it for good.
func TestHandoverKeepsSocketsNonblocking(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	_, files, err := (sockets{tcp: ln}).files()
	if err != nil {
		t.Fatal(err)
	}
	defer closeFiles(files)
	fd, err := descriptor(files[0])
	if err != nil {
		t.Fatal(err)
	}
	flags, _, errno := syscall.Syscall(syscall.SYS_FCNTL, uintptr(fd), syscall.F_GETFL, 0)
	if errno != 0 {
		t.Fatal(errno)
	}
	if flags&syscall.O_NONBLOCK == 0 {
		t.Fatal("the socket blocks now")
	}
}
