package gateway

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/testclient"
	"github.com/bymiti/mtserver/internal/transport"
	"github.com/bymiti/mtserver/pkg/wire"
)

// connect opens a session and drops its connection when the test ends.
func connect(t *testing.T, dial testclient.Dial) *testclient.Client {
	t.Helper()
	c, err := testclient.Connect(testContext(t), dial)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = c.Drop() })
	return c
}

func call(t *testing.T, c *testclient.Client, name string, body any) protocol.Message {
	t.Helper()
	m, err := c.Call(testContext(t), roomTarget, name, body)
	if err != nil {
		t.Fatalf("call %s: %v", name, err)
	}
	return m
}

func wantRejected(t *testing.T, err error, code protocol.Code) {
	t.Helper()
	var se *testclient.ServerError
	if !errors.As(err, &se) || se.Code != code {
		t.Fatalf("got %v, want a %s error", err, code)
	}
}

// TestDropAndResume connects, drops the connection and resumes the same
// session with its token, over each transport. A message the room sent
// while the client was away arrives after the resume, and numbering goes
// on where it stopped.
func TestDropAndResume(t *testing.T) {
	for _, name := range []string{"tcp", "websocket"} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, nil)
			ctx := testContext(t)
			c := connect(t, e.dialers()[name])
			session := c.Session()
			firstToken := bytes.Clone(c.Token())

			if ttl, err := e.store.TTL(ctx, session); err != nil || ttl <= 0 {
				t.Fatalf("token TTL in Redis = %v, %v; want a positive TTL", ttl, err)
			}

			reply := call(t, c, "echo", "before")
			if reply.Kind != protocol.KindReply || reply.Body != "before" || reply.ID != 1 || reply.Target != roomTarget {
				t.Fatalf("first reply: %+v", reply)
			}

			if err := c.Drop(); err != nil {
				t.Fatal(err)
			}
			e.waitDetached(t, session)
			e.pushFromRoom(t, session, "while_away", uint64(42))

			resumed, err := c.Resume(ctx)
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if resumed.Session != session {
				t.Fatalf("resumed session %q, want %q", resumed.Session, session)
			}
			if resumed.LastReceived != 1 {
				t.Fatalf("server last received %d, want 1", resumed.LastReceived)
			}
			if bytes.Equal(resumed.Token, firstToken) {
				t.Fatal("resume did not issue a new token")
			}

			missed, err := c.NextSession(ctx)
			if err != nil {
				t.Fatalf("replayed message: %v", err)
			}
			if missed.Kind != protocol.KindMessage || missed.Name != "while_away" || missed.Body != uint64(42) ||
				missed.ID != 2 || missed.Target != roomTarget {
				t.Fatalf("replayed message: %+v", missed)
			}

			reply = call(t, c, "echo", "after")
			if reply.Body != "after" || reply.ID != 3 || reply.ReplyTo != 2 {
				t.Fatalf("reply after resume: %+v", reply)
			}

			// Tokens work once: the first one is spent.
			_, err = c.ResumeWith(ctx, firstToken)
			wantRejected(t, err, protocol.CodeResumeRejected)

			// The session still works on its current connection.
			if reply := call(t, c, "echo", "still"); reply.Body != "still" {
				t.Fatalf("reply after a rejected resume: %+v", reply)
			}
		})
	}
}

// TestResumeTakesOverLiveConnection resumes before the server noticed the
// old connection drop; the new connection takes over and the old one is
// closed.
func TestResumeTakesOverLiveConnection(t *testing.T) {
	e := newEnv(t, nil)
	for name, dial := range e.dialers() {
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			old := connect(t, dial)
			call(t, old, "echo", 1)

			moved := *old // the same session state, on a second connection
			if _, err := moved.Resume(ctx); err != nil {
				t.Fatalf("resume: %v", err)
			}
			t.Cleanup(func() { _ = moved.Drop() })
			if _, err := old.Next(ctx); err == nil {
				t.Fatal("the replaced connection still delivers messages")
			}
			if reply := call(t, &moved, "echo", 2); reply.Body != int64(2) {
				t.Fatalf("reply on the new connection: %+v", reply)
			}
		})
	}
}

func TestResumeRejected(t *testing.T) {
	e := newEnv(t, nil)
	ctx := testContext(t)

	t.Run("wrong token", func(t *testing.T) {
		c := connect(t, testclient.TCP(e.tcp))
		_ = c.Drop()
		_, err := c.ResumeWith(ctx, bytes.Repeat([]byte{7}, protocol.TokenLen))
		wantRejected(t, err, protocol.CodeResumeRejected)
		// A failed guess does not burn the real token.
		if _, err := c.Resume(ctx); err != nil {
			t.Fatalf("resume with the real token: %v", err)
		}
	})

	t.Run("stale acknowledgement", func(t *testing.T) {
		c := connect(t, testclient.TCP(e.tcp))
		call(t, c, "echo", 1)
		call(t, c, "echo", 2)
		if err := c.Ping(ctx); err != nil { // acknowledges both replies
			t.Fatal(err)
		}
		if m, err := c.Next(ctx); err != nil || m.Kind != protocol.KindPong {
			t.Fatalf("pong: %+v, %v", m, err)
		}
		_ = c.Drop()
		e.waitDetached(t, c.Session())
		// A resume that claims fewer messages than were acknowledged cannot
		// be served: the server no longer holds the ones in between.
		conn := rawConn(t, testclient.TCP(e.tcp))
		resume, err := protocol.Resume{
			Versions: []uint64{1}, MaxFrame: 4096, Session: c.Session(),
			Token: c.Token(), LastReceived: 1,
		}.Message()
		if err != nil {
			t.Fatal(err)
		}
		sendRaw(t, conn, resume)
		readFatal(t, conn, protocol.CodeResumeRejected)
	})

	t.Run("bye with resume keeps the session", func(t *testing.T) {
		c := connect(t, testclient.TCP(e.tcp))
		bye, err := protocol.Bye{Resume: true}.Message()
		if err != nil {
			t.Fatal(err)
		}
		if err := c.SendRaw(ctx, bye); err != nil {
			t.Fatal(err)
		}
		e.waitDetached(t, c.Session())
		if _, err := c.Resume(ctx); err != nil {
			t.Fatalf("resume after a bye that kept the session: %v", err)
		}
	})

	t.Run("bye ends the session", func(t *testing.T) {
		c := connect(t, testclient.TCP(e.tcp))
		if err := c.Bye(ctx); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the token to be deleted", func() bool {
			ttl, err := e.store.TTL(ctx, c.Session())
			return err == nil && ttl < 0
		})
		_, err := c.Resume(ctx)
		wantRejected(t, err, protocol.CodeResumeRejected)
	})
}

// TestSessionExpires checks that a session not resumed within the resume
// window ends, and its token with it.
func TestSessionExpires(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.ResumeWindow = 200 * time.Millisecond })
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	if got := c.Welcome().ResumeWindowMS; got != 200 {
		t.Fatalf("resume_window_ms = %d, want 200", got)
	}
	_ = c.Drop()
	eventually(t, "the session to end", func() bool {
		ttl, err := e.store.TTL(ctx, c.Session())
		return err == nil && ttl < 0 && e.srv.lookupSession(c.Session()) == nil
	})
	_, err := c.Resume(ctx)
	wantRejected(t, err, protocol.CodeResumeRejected)
}

// TestSilentClientIsDropped checks that a client that stops sending pings
// loses its connection but keeps a resumable session.
func TestSilentClientIsDropped(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.Heartbeat = 50 * time.Millisecond })
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	if got := c.Welcome().HeartbeatMS; got != 50 {
		t.Fatalf("heartbeat_ms = %d, want 50", got)
	}
	if _, err := c.Next(ctx); err == nil {
		t.Fatal("a silent client kept its connection")
	}
	if _, err := c.Resume(ctx); err != nil {
		t.Fatalf("resume after a heartbeat timeout: %v", err)
	}
}

func TestPingAcknowledges(t *testing.T) {
	e := newEnv(t, nil)
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	call(t, c, "echo", "x")
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	m, err := c.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	hb, err := protocol.ParseHeartbeat(m)
	if err != nil || m.Kind != protocol.KindPong || hb.LastReceived != 1 {
		t.Fatalf("pong: %+v, %v", m, err)
	}
}

func TestUnknownTarget(t *testing.T) {
	e := newEnv(t, nil)
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	missing := protocol.Target{Type: protocol.TargetRoom, ID: 999}
	for _, target := range []protocol.Target{missing, {}} {
		m, err := c.Call(ctx, target, "join", nil)
		if err != nil {
			t.Fatal(err)
		}
		body, err := protocol.ParseError(m)
		if err != nil || body.Code != protocol.CodeNotFound || m.Target != target {
			t.Fatalf("answer for %+v: %+v (%v)", target, m, err)
		}
	}
	// A one-way message to nowhere gets an unsolicited error.
	if _, err := c.Message(ctx, missing, "move", nil); err != nil {
		t.Fatal(err)
	}
	m, err := c.NextSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if m.Kind != protocol.KindError || m.ReplyTo != 0 || m.ID == 0 {
		t.Fatalf("unsolicited error: %+v", m)
	}
}

func TestRoomErrorReachesClient(t *testing.T) {
	e := newEnv(t, nil)
	c := connect(t, testclient.WebSocket(e.ws))
	m := call(t, c, "dance", nil)
	body, err := protocol.ParseError(m)
	if err != nil || body.Code != protocol.CodeBadRequest {
		t.Fatalf("got %+v (%v)", m, err)
	}
}

// rawConn opens a transport connection without a handshake.
func rawConn(t *testing.T, dial testclient.Dial) transport.Conn {
	t.Helper()
	conn, err := dial(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// rawSession starts a session on a connection of its own, which answers
// nothing the server sends, pings included.
func rawSession(t *testing.T, dial testclient.Dial) (conn transport.Conn, session string) {
	t.Helper()
	conn = rawConn(t, dial)
	hello, err := protocol.Hello{Versions: protocol.SupportedVersions, MaxFrame: wire.DefaultMaxFrame}.Message()
	if err != nil {
		t.Fatal(err)
	}
	sendRaw(t, conn, hello)
	w, err := protocol.ParseWelcome(readRaw(t, conn))
	if err != nil {
		t.Fatal(err)
	}
	return conn, w.Session
}

func readRaw(t *testing.T, conn transport.Conn) protocol.Message {
	t.Helper()
	p, err := conn.Read(testContext(t))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	m, err := protocol.Unmarshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// readUntil reads messages up to the first one stop accepts, and returns it.
func readUntil(t *testing.T, conn transport.Conn, stop func(protocol.Message) bool) protocol.Message {
	t.Helper()
	for {
		if m := readRaw(t, conn); stop(m) {
			return m
		}
	}
}

// readOverflow reads up to the bye, which must say the session ended with
// reason overflow.
func readOverflow(t *testing.T, conn transport.Conn) {
	t.Helper()
	m := readUntil(t, conn, func(m protocol.Message) bool { return m.Kind == protocol.KindBye })
	if bye, err := protocol.ParseBye(m); err != nil || bye.Resume || bye.Reason != "overflow" {
		t.Fatalf("got %+v (%v), want a final bye", bye, err)
	}
}

func sendRaw(t *testing.T, conn transport.Conn, m protocol.Message) {
	t.Helper()
	p, err := m.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Write(testContext(t), p); err != nil {
		t.Fatal(err)
	}
}

// readFatal reads a connection error and checks that the server then
// closes the connection.
func readFatal(t *testing.T, conn transport.Conn, code protocol.Code) {
	t.Helper()
	ctx := testContext(t)
	p, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	m, err := protocol.Unmarshal(p)
	if err != nil {
		t.Fatal(err)
	}
	body, err := protocol.ParseError(m)
	if err != nil || body.Code != code || m.ID != 0 {
		t.Fatalf("got %+v (%v), want a %s connection error", m, err, code)
	}
	if _, err := conn.Read(ctx); err == nil {
		t.Fatal("the connection stayed open after a fatal error")
	}
}

func TestHandshakeErrors(t *testing.T) {
	e := newEnv(t, nil)

	t.Run("request before handshake", func(t *testing.T) {
		conn := rawConn(t, testclient.TCP(e.tcp))
		sendRaw(t, conn, protocol.Message{Kind: protocol.KindRequest, ID: 1, Name: "join"})
		readFatal(t, conn, protocol.CodeProtocolViolation)
	})

	t.Run("no common version", func(t *testing.T) {
		conn := rawConn(t, testclient.WebSocket(e.ws))
		hello, err := protocol.Hello{Versions: []uint64{99}, MaxFrame: 4096}.Message()
		if err != nil {
			t.Fatal(err)
		}
		sendRaw(t, conn, hello)
		readFatal(t, conn, protocol.CodeUnsupportedVersion)
	})

	t.Run("garbage", func(t *testing.T) {
		conn := rawConn(t, testclient.TCP(e.tcp))
		if err := conn.Write(testContext(t), []byte{0xff, 0, 0}); err != nil {
			t.Fatal(err)
		}
		readFatal(t, conn, protocol.CodeBadFrame)
	})

	t.Run("unknown session", func(t *testing.T) {
		c := connect(t, testclient.TCP(e.tcp))
		other := connect(t, testclient.TCP(e.tcp))
		_ = c.Drop()
		// The other session's token does not resume this one.
		_, err := c.ResumeWith(testContext(t), other.Token())
		wantRejected(t, err, protocol.CodeResumeRejected)
	})
}

func TestOutOfOrderMessageIsFatal(t *testing.T) {
	e := newEnv(t, nil)
	conn := rawConn(t, testclient.TCP(e.tcp))
	hello, err := protocol.Hello{Versions: []uint64{1}, MaxFrame: 4096}.Message()
	if err != nil {
		t.Fatal(err)
	}
	sendRaw(t, conn, hello)
	if _, err := conn.Read(testContext(t)); err != nil {
		t.Fatal(err)
	}
	sendRaw(t, conn, protocol.Message{Kind: protocol.KindRequest, ID: 5, Name: "x", Target: roomTarget})
	readFatal(t, conn, protocol.CodeProtocolViolation)
}

// TestShutdownAsksClientsToResume stops the server and checks that a
// connected client is told to come back and resume, and that it can resume
// on the next server.
func TestShutdownAsksClientsToResume(t *testing.T) {
	for _, name := range []string{"tcp", "websocket"} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, nil)
			c := connect(t, e.dialers()[name])
			call(t, c, "echo", nil)
			e.pushFromRoom(t, c.Session(), "news", nil)

			stopped := make(chan struct{})
			go func() {
				e.stop()
				close(stopped)
			}()
			ctx := testContext(t)
			news, err := c.NextSession(ctx)
			if err != nil || news.Name != "news" {
				t.Fatalf("pending message before bye: %+v, %v", news, err)
			}
			m, err := c.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			bye, err := protocol.ParseBye(m)
			if err != nil || !bye.Resume || bye.Reason != "shutdown" {
				t.Fatalf("got %+v (%v), want a bye that asks to resume", m, err)
			}
			<-stopped

			next := newEnv(t, nil)
			resumed, err := c.ResumeOn(ctx, next.dialers()[name])
			if err != nil {
				t.Fatalf("resume on the next server: %v", err)
			}
			if resumed.LastReceived != 1 {
				t.Fatalf("server last received %d, want 1", resumed.LastReceived)
			}
			if reply := call(t, c, "echo", "again"); reply.Body != "again" || reply.ID != 3 {
				t.Fatalf("reply on the next server: %+v", reply)
			}
		})
	}
}

// TestReplayLimitEndsSession checks that a session whose client stops
// acknowledging ends once the replay buffer is full, since it could no
// longer replay everything the client may have missed.
func TestReplayLimitEndsSession(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.ReplayLimit = 3 })
	ctx := testContext(t)
	conn, session := rawSession(t, testclient.TCP(e.tcp))
	for i := range 4 {
		e.pushFromRoom(t, session, "flood", uint64(i))
	}
	readOverflow(t, conn)
	eventually(t, "the token to be deleted", func() bool {
		ttl, err := e.store.TTL(ctx, session)
		return err == nil && ttl < 0
	})
}

// TestClientReplaysAfterResume sends a request on a connection that is
// already gone; the client resends it after resuming and gets its reply.
func TestClientReplaysAfterResume(t *testing.T) {
	for _, name := range []string{"tcp", "websocket"} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, nil)
			ctx := testContext(t)
			c := connect(t, e.dialers()[name])
			call(t, c, "echo", "first")
			_ = c.Drop()
			e.waitDetached(t, c.Session())

			id, _ := c.Request(ctx, roomTarget, "echo", "lost in transit") // fails: the connection is closed
			resumed, err := c.Resume(ctx)
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			if resumed.LastReceived != 1 {
				t.Fatalf("server last received %d, want 1", resumed.LastReceived)
			}
			m, err := c.NextSession(ctx)
			if err != nil || m.Kind != protocol.KindReply || m.ReplyTo != id || m.Body != "lost in transit" {
				t.Fatalf("reply to the resent request: %+v, %v", m, err)
			}
		})
	}
}

// TestLargeFrames echoes a body well past small WebSocket message limits
// over both transports.
func TestLargeFrames(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MaxFrame = wire.DefaultMaxFrame })
	body := bytes.Repeat([]byte("gopher"), 100_000) // 600 KB, under the 1 MiB frame limit
	for name, dial := range e.dialers() {
		t.Run(name, func(t *testing.T) {
			c := connect(t, dial)
			m := call(t, c, "echo", body)
			got, ok := m.Body.([]byte)
			if m.Kind != protocol.KindReply || !ok || !bytes.Equal(got, body) {
				t.Fatalf("echo of %d bytes came back as a %s of %T", len(body), m.Kind, m.Body)
			}
		})
	}
}

// TestSessionEndedHook checks that the hook hears of sessions that end for
// good, by bye or by expiry, but not of a drop inside the resume window or
// of a session saved at shutdown, and that a session is no longer live by
// the time the hook hears of it.
func TestSessionEndedHook(t *testing.T) {
	ended := make(chan string, 4)
	var srv atomic.Pointer[Server]
	e := newEnv(t, func(c *Config) {
		c.ResumeWindow = 300 * time.Millisecond
		c.SessionEnded = func(id string) {
			if srv.Load().SessionLive(id) {
				t.Errorf("session %q is still live as its end is reported", id)
			}
			ended <- id
		}
	})
	srv.Store(e.srv)
	ctx := testContext(t)
	wantEnded := func(id string) {
		t.Helper()
		select {
		case got := <-ended:
			if got != id {
				t.Fatalf("ended %q, want %q", got, id)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("session %q did not end", id)
		}
	}

	byeClient := connect(t, testclient.TCP(e.tcp))
	if !e.srv.SessionLive(byeClient.Session()) {
		t.Fatal("a connected session is not live")
	}
	if err := byeClient.Bye(ctx); err != nil {
		t.Fatal(err)
	}
	wantEnded(byeClient.Session())

	dropped := connect(t, testclient.TCP(e.tcp))
	_ = dropped.Drop()
	live := connect(t, testclient.TCP(e.tcp)) // still connected at shutdown
	select {
	case id := <-ended:
		t.Fatalf("session %q ended while still resumable", id)
	case <-time.After(100 * time.Millisecond):
	}
	if !e.srv.SessionLive(dropped.Session()) {
		t.Fatal("a dropped session is not live while it may resume")
	}
	wantEnded(dropped.Session())

	e.stop()
	select {
	case id := <-ended:
		t.Fatalf("session %q ended at shutdown, want it saved", id)
	default:
	}
	_ = live
}
