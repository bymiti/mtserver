package gateway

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

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/router"
	"github.com/bymiti/mtserver/internal/store"
	"github.com/bymiti/mtserver/internal/testclient"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// testRoom is the room ID the echo room answers for.
const testRoom = 1

var roomTarget = protocol.Target{Type: protocol.TargetRoom, ID: testRoom}

// runID sets this run's Redis keys apart, so concurrent runs against the
// same Redis cannot delete each other's sessions. Every server in one test
// shares the test's keys, as servers taking over from each other would.
var runID = rand.Text()

// env is a running gateway with an echo room, backed by the test Redis.
type env struct {
	srv    *Server
	bus    *bus.Local
	router *router.Router
	store  *SessionStore
	tcp    string // TCP address
	ws     string // WebSocket URL
	// udpHost is the host clients send datagrams to, at the port a
	// binding names.
	udpHost string
	stop    func() // shuts the gateway down and waits for it; safe to repeat
}

// redisOrSkip connects to the test Redis, or skips the test when it is not
// configured.
func redisOrSkip(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if url == "" {
		t.Skip("MTSERVER_TEST_REDIS_URL is not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	rdb, err := store.OpenRedis(ctx, url)
	if err != nil {
		t.Fatalf("redis: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

// newEnv starts a gateway on loopback ports. edit may change its config.
// Everything it starts stops when the test ends.
func newEnv(t *testing.T, edit func(*Config)) *env {
	t.Helper()
	return newEnvUDP(t, edit, true)
}

// newEnvUDP starts a gateway as newEnv does, with a UDP socket only when
// withUDP is set.
func newEnvUDP(t *testing.T, edit func(*Config), withUDP bool) *env {
	t.Helper()
	return newEnvOn(t, edit, withUDP, func(ln net.Listener) net.Listener { return ln })
}

// newEnvOn starts a gateway as newEnvUDP does, on its TCP and WebSocket
// listeners passed through wrap.
func newEnvOn(t *testing.T, edit func(*Config), withUDP bool, wrap func(net.Listener) net.Listener) *env {
	t.Helper()
	rdb := redisOrSkip(t)
	prefix := "mtserver:test:" + runID + ":" + t.Name() + ":"
	t.Cleanup(func() { deleteKeys(rdb, prefix) })

	e := &env{bus: bus.NewLocal(), store: NewSessionStore(rdb, prefix)}
	e.router = router.New(e.bus)
	cfg := Config{
		Bus: e.bus, Sessions: e.store,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		ShutdownTimeout: 2 * time.Second,
	}
	if edit != nil {
		edit(&cfg)
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	e.srv = srv

	tcp := listen(t)
	ws := listen(t)
	var udp *net.UDPConn
	if withUDP {
		udp = listenUDP(t)
		e.udpHost = "127.0.0.1"
	}
	e.tcp = tcp.Addr().String()
	e.ws = "ws://" + ws.Addr().String() + "/"

	startEchoRoom(t, e)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, Listeners{TCP: wrap(tcp), WebSocket: wrap(ws), UDP: udp}) }()
	e.stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Serve: %v", err)
		}
	})
	t.Cleanup(e.stop)
	return e
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func listenUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	var lc net.ListenConfig
	pc, err := lc.ListenPacket(t.Context(), "udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return pc.(*net.UDPConn)
}

func deleteKeys(rdb *redis.Client, prefix string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for key := range rdb.Scan(ctx, 0, prefix+"*", 100).Iterator().Vals(ctx) {
		rdb.Del(ctx, key)
	}
}

// startEchoRoom runs room testRoom on the bus. It replies to "echo"
// requests with their body and answers anything else with bad_request.
func startEchoRoom(t *testing.T, e *env) {
	t.Helper()
	sub, err := e.bus.Subscribe(bus.Room(testRoom), 16)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		for env := range sub.C() {
			if env.Message.Kind != protocol.KindRequest {
				continue
			}
			var err error
			if env.Message.Name == "echo" {
				err = e.router.Reply(context.Background(), env, env.Message.Body)
			} else {
				err = e.router.ReplyError(context.Background(), env, protocol.CodeBadRequest, "unknown request")
			}
			if err != nil {
				t.Errorf("echo room: %v", err)
			}
		}
	})
	t.Cleanup(func() {
		sub.Close()
		wg.Wait()
	})
}

// dialers returns the two transports, so a test runs over both.
func (e *env) dialers() map[string]testclient.Dial {
	return map[string]testclient.Dial{
		"tcp":       testclient.TCP(e.tcp),
		"websocket": testclient.WebSocket(e.ws),
	}
}

// pushFromRoom sends a one-way message from the echo room to a session.
func (e *env) pushFromRoom(t *testing.T, session, name string, body any) {
	t.Helper()
	m := protocol.Message{Kind: protocol.KindMessage, Name: name, Body: body}
	if err := e.router.ToClient(t.Context(), bus.Room(testRoom), session, m); err != nil {
		t.Fatalf("room to client: %v", err)
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// eventually retries cond until it holds or a few seconds pass.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitDetached waits until the server has noticed that the session's
// connection dropped.
func (e *env) waitDetached(t *testing.T, session string) {
	t.Helper()
	eventually(t, "the session to be detached", func() bool {
		ss := e.srv.lookupSession(session)
		if ss == nil {
			return false
		}
		ss.mu.Lock()
		defer ss.mu.Unlock()
		return ss.conn == nil
	})
}
