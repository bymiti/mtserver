package gateway

import (
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/testclient"
)

// TestResumeRightAfterShutdownBye resumes on the next server as soon as the
// bye arrives, while the old server may still be shutting down, as clients
// do during a core update. The session's state must already be in Redis.
func TestResumeRightAfterShutdownBye(t *testing.T) {
	for _, name := range []string{"tcp", "websocket"} {
		t.Run(name, func(t *testing.T) {
			old := newEnv(t, nil)
			next := newEnv(t, nil)
			ctx := testContext(t)
			c := connect(t, old.dialers()[name])
			call(t, c, "echo", "before")
			old.pushFromRoom(t, c.Session(), "news", uint64(1))

			stopped := make(chan struct{})
			go func() {
				old.stop()
				close(stopped)
			}()
			defer func() { <-stopped }()
			if news, err := c.NextSession(ctx); err != nil || news.Name != "news" {
				t.Fatalf("pending message before bye: %+v, %v", news, err)
			}
			m, err := c.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if bye, err := protocol.ParseBye(m); err != nil || !bye.Resume {
				t.Fatalf("got %+v (%v), want a bye that asks to resume", m, err)
			}
			ttl, err := old.store.TTL(ctx, c.Session())
			if err != nil || ttl <= 0 || ttl > old.srv.cfg.ResumeWindow {
				t.Fatalf("token time to live after the bye: %v, %v; want the resume window", ttl, err)
			}

			resumed, err := c.ResumeOn(ctx, next.dialers()[name])
			if err != nil {
				t.Fatalf("resume right after the bye: %v", err)
			}
			if resumed.LastReceived != 1 {
				t.Fatalf("server last received %d, want 1", resumed.LastReceived)
			}
			if reply := call(t, c, "echo", "after"); reply.Body != "after" || reply.ID != 3 || reply.ReplyTo != 2 {
				t.Fatalf("reply on the next server: %+v", reply)
			}
		})
	}
}

// TestShutdownKeepsBufferedMessages publishes many messages to a detached
// session and stops the server at once. Messages still waiting in the bus
// at shutdown are saved with the rest, so the next server replays them all.
func TestShutdownKeepsBufferedMessages(t *testing.T) {
	const n = 300
	first := newEnv(t, func(c *Config) { c.SessionBuffer = 2 * n })
	ctx := testContext(t)
	c := connect(t, testclient.TCP(first.tcp))
	_ = c.Drop()
	first.waitDetached(t, c.Session())
	// Holding the session's lock keeps the pump from taking messages in,
	// so they are still waiting in the bus when shutdown begins.
	ss := first.srv.lookupSession(c.Session())
	ss.mu.Lock()
	for i := range uint64(n) {
		first.pushFromRoom(t, c.Session(), "tick", i)
	}
	stopped := make(chan struct{})
	go func() {
		first.stop()
		close(stopped)
	}()
	time.Sleep(50 * time.Millisecond) // let shutdown reach the session
	ss.mu.Unlock()
	<-stopped

	next := newEnv(t, nil)
	if _, err := c.ResumeOn(ctx, testclient.TCP(next.tcp)); err != nil {
		t.Fatalf("resume on the next server: %v", err)
	}
	for i := range uint64(n) {
		m, err := c.NextSession(ctx)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if m.Name != "tick" || m.ID != i+1 || m.Body != i {
			t.Fatalf("message %d: %+v", i, m)
		}
	}
}

// TestClaimDuringShutdownKeepsState claims a saved session on a server that
// is shutting down and so cannot restore it. The claim must leave the
// saved state in Redis, so the client can still resume on another server.
func TestClaimDuringShutdownKeepsState(t *testing.T) {
	first := newEnv(t, nil)
	ctx := testContext(t)
	c := connect(t, testclient.TCP(first.tcp))
	call(t, c, "echo", "before")
	_ = c.Drop()
	first.waitDetached(t, c.Session())
	first.pushFromRoom(t, c.Session(), "while_away", uint64(7))
	first.stop()

	stopping := newEnv(t, nil)
	stopping.stop()
	sess, f := stopping.srv.claimSession(c.Session(), c.Token(), protocol.NewResumeToken(), 4096)
	if sess != nil || f != dropped {
		t.Fatalf("claim on a stopped server: %v, %v; want the connection dropped", sess, f)
	}

	next := newEnv(t, nil)
	if _, err := c.ResumeOn(ctx, testclient.TCP(next.tcp)); err != nil {
		t.Fatalf("resume on the next server: %v", err)
	}
	if m, err := c.NextSession(ctx); err != nil || m.Name != "while_away" || m.ID != 2 {
		t.Fatalf("replayed message: %+v, %v", m, err)
	}
}

// TestHoldThenRestore hands sessions over the way a core update does. Once
// the old server holds, a client's request is neither counted nor routed,
// while rooms still reach the session. The next server restores the saved
// sessions before any client resumes, so rooms reach them at once; the
// client that resumes gets what was sent meanwhile and resends its held
// request, and a session whose client never comes back ends when its
// resume window closes.
func TestHoldThenRestore(t *testing.T) {
	old := newEnv(t, nil)
	ended := make(chan string, 4)
	next := newEnv(t, func(c *Config) {
		c.ResumeWindow = 300 * time.Millisecond
		c.SessionEnded = func(id string) { ended <- id }
	})
	ctx := testContext(t)
	c := connect(t, testclient.TCP(old.tcp))
	gone := connect(t, testclient.TCP(old.tcp))
	call(t, c, "echo", "before")

	old.srv.Hold()
	if _, err := c.Request(ctx, roomTarget, "echo", "held"); err != nil {
		t.Fatal(err)
	}
	old.pushFromRoom(t, c.Session(), "news", uint64(1))
	if m, err := c.NextSession(ctx); err != nil || m.Name != "news" {
		t.Fatalf("message after the hold: %+v, %v", m, err)
	}
	old.stop()
	saved := old.srv.SavedSessions()
	if len(saved) != 2 {
		t.Fatalf("saved sessions %v, want two", saved)
	}

	next.srv.Restore(saved)
	if !next.srv.SessionLive(c.Session()) || !next.srv.SessionLive(gone.Session()) {
		t.Fatal("restored sessions are not live")
	}
	next.pushFromRoom(t, c.Session(), "while_away", uint64(2))

	resumed, err := c.ResumeOn(ctx, testclient.TCP(next.tcp))
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if resumed.LastReceived != 1 {
		t.Fatalf("server last received %d, want 1: the held request was counted", resumed.LastReceived)
	}
	if m, err := c.NextSession(ctx); err != nil || m.Name != "while_away" {
		t.Fatalf("message sent before the resume: %+v, %v", m, err)
	}
	if m, err := c.NextSession(ctx); err != nil || m.Kind != protocol.KindReply || m.ReplyTo != 2 || m.Body != "held" {
		t.Fatalf("reply to the held request: %+v, %v", m, err)
	}

	select {
	case id := <-ended:
		if id != gone.Session() {
			t.Fatalf("session %s ended, want %s", id, gone.Session())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the session that never resumed did not end")
	}
	if next.srv.SessionLive(gone.Session()) {
		t.Fatal("the session that never resumed is still live")
	}
}
