package gateway

import (
	"bytes"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/testclient"
	"github.com/goforgames/gopherserver/internal/transport"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// rawResume sends a resume for c's session on a new connection and returns
// that connection without reading the answer.
func rawResume(t *testing.T, dial testclient.Dial, c *testclient.Client, token []byte, maxFrame uint64) transport.Conn {
	t.Helper()
	conn := rawConn(t, dial)
	m, err := protocol.Resume{
		Versions: protocol.SupportedVersions, MaxFrame: maxFrame, Session: c.Session(),
		Token: token, LastReceived: c.LastReceived(),
	}.Message()
	if err != nil {
		t.Fatal(err)
	}
	sendRaw(t, conn, m)
	return conn
}

// readResumed reads the answer to a resume and checks it is resumed.
func readResumed(t *testing.T, conn transport.Conn) protocol.Resumed {
	t.Helper()
	p, err := conn.Read(testContext(t))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	m, err := protocol.Unmarshal(p)
	if err != nil {
		t.Fatal(err)
	}
	r, err := protocol.ParseResumed(m)
	if err != nil {
		t.Fatalf("got %+v (%v), want resumed", m, err)
	}
	return r
}

// TestResumeAfterRestart stops the server while a session is detached with
// a message waiting for it, starts a new server on the same Redis, and
// resumes there: the waiting message is replayed and numbering goes on.
func TestResumeAfterRestart(t *testing.T) {
	for _, name := range []string{"tcp", "websocket"} {
		t.Run(name, func(t *testing.T) {
			first := newEnv(t, nil)
			ctx := testContext(t)
			c := connect(t, first.dialers()[name])
			call(t, c, "echo", "before")
			_ = c.Drop()
			first.waitDetached(t, c.Session())
			first.pushFromRoom(t, c.Session(), "while_away", uint64(7))
			first.stop()

			next := newEnv(t, nil)
			resumed, err := c.ResumeOn(ctx, next.dialers()[name])
			if err != nil {
				t.Fatalf("resume on the next server: %v", err)
			}
			if resumed.LastReceived != 1 {
				t.Fatalf("server last received %d, want 1", resumed.LastReceived)
			}
			missed, err := c.NextSession(ctx)
			if err != nil || missed.Name != "while_away" || missed.ID != 2 || missed.Body != uint64(7) {
				t.Fatalf("replayed message: %+v, %v", missed, err)
			}
			if reply := call(t, c, "echo", "after"); reply.Body != "after" || reply.ID != 3 || reply.ReplyTo != 2 {
				t.Fatalf("reply on the next server: %+v", reply)
			}
		})
	}
}

// TestRestoredSessionIsClaimedOnce checks that the state a stopped server
// saved is taken by the first resume, so a second server cannot restore
// the same session again.
func TestRestoredSessionIsClaimedOnce(t *testing.T) {
	first := newEnv(t, nil)
	ctx := testContext(t)
	c := connect(t, testclient.TCP(first.tcp))
	call(t, c, "echo", 1)
	_ = c.Drop()
	first.waitDetached(t, c.Session())
	first.stop()

	second := newEnv(t, nil)
	if _, err := c.ResumeOn(ctx, testclient.TCP(second.tcp)); err != nil {
		t.Fatalf("resume on the second server: %v", err)
	}
	call(t, c, "echo", 2) // confirms the new token
	third := newEnv(t, nil)
	_, err := c.ResumeOn(ctx, testclient.TCP(third.tcp))
	wantRejected(t, err, protocol.CodeResumeRejected)
}

// TestUnreadResumedKeepsToken resumes on a connection that drops before
// the client reads the resumed reply. The token it used still works, and
// stops working once the client has used a later connection.
func TestUnreadResumedKeepsToken(t *testing.T) {
	for _, name := range []string{"tcp", "websocket"} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, nil)
			ctx := testContext(t)
			dial := e.dialers()[name]
			c := connect(t, dial)
			call(t, c, "echo", 1)
			_ = c.Drop()
			e.waitDetached(t, c.Session())

			lost := rawResume(t, dial, c, c.Token(), wire.DefaultMaxFrame)
			readResumed(t, lost) // the server sent it; the client never saw it
			_ = lost.Close()
			e.waitDetached(t, c.Session())

			held := bytes.Clone(c.Token())
			if _, err := c.Resume(ctx); err != nil {
				t.Fatalf("resume with the token whose reply was lost: %v", err)
			}
			call(t, c, "echo", 2) // the first message confirms the new token
			_, err := c.ResumeWith(ctx, held)
			wantRejected(t, err, protocol.CodeResumeRejected)
		})
	}
}

// TestPendingTokenWorksBeforeConfirmation resumes, reads the resumed reply
// and drops before sending anything. The token from that reply works, and
// the one before it stops working.
func TestPendingTokenWorksBeforeConfirmation(t *testing.T) {
	e := newEnv(t, nil)
	ctx := testContext(t)
	dial := testclient.TCP(e.tcp)
	c := connect(t, dial)
	_ = c.Drop()
	e.waitDetached(t, c.Session())
	first := bytes.Clone(c.Token())

	conn := rawResume(t, dial, c, first, wire.DefaultMaxFrame)
	r := readResumed(t, conn)
	_ = conn.Close()
	e.waitDetached(t, c.Session())

	if _, err := c.ResumeWith(ctx, r.Token); err != nil {
		t.Fatalf("resume with the unconfirmed token: %v", err)
	}
	_ = c.Drop()
	e.waitDetached(t, c.Session())
	_, err := c.ResumeWith(ctx, first)
	wantRejected(t, err, protocol.CodeResumeRejected)
}

// TestRejectionHidesSession checks that a resume with a wrong token gets
// the same answer whether or not the session exists, and nothing about
// its messages.
func TestRejectionHidesSession(t *testing.T) {
	e := newEnv(t, nil)
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	call(t, c, "echo", 1)
	_ = c.Drop()
	e.waitDetached(t, c.Session())

	wrong := bytes.Repeat([]byte{9}, protocol.TokenLen)
	probe := func(session string, lastReceived uint64) string {
		t.Helper()
		conn := rawConn(t, testclient.TCP(e.tcp))
		m, err := protocol.Resume{
			Versions: protocol.SupportedVersions, MaxFrame: 4096, Session: session,
			Token: wrong, LastReceived: lastReceived,
		}.Message()
		if err != nil {
			t.Fatal(err)
		}
		sendRaw(t, conn, m)
		p, err := conn.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		m, err = protocol.Unmarshal(p)
		if err != nil {
			t.Fatal(err)
		}
		body, err := protocol.ParseError(m)
		if err != nil || body.Code != protocol.CodeResumeRejected {
			t.Fatalf("got %+v (%v), want resume_rejected", m, err)
		}
		return body.Text
	}
	known := probe(c.Session(), 99)
	if unknown := probe("no-such-session", 0); unknown != known {
		t.Fatalf("answers differ: %q for a real session, %q for a fake one", known, unknown)
	}
}

// TestResumeWithSmallerFrameLimit holds a message larger than the frame
// limit a resume asks for. The resume is rejected with the size it needs
// and leaves the session as it was, so a resume with a large enough limit
// still gets the message.
func TestResumeWithSmallerFrameLimit(t *testing.T) {
	e := newEnv(t, nil)
	ctx := testContext(t)
	dial := testclient.TCP(e.tcp)
	c := connect(t, dial)
	_ = c.Drop()
	e.waitDetached(t, c.Session())
	big := bytes.Repeat([]byte("x"), 10_000)
	e.pushFromRoom(t, c.Session(), "big", big)

	conn := rawResume(t, dial, c, c.Token(), wire.MinFrameLimit)
	p, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m, err := protocol.Unmarshal(p)
	if err != nil {
		t.Fatal(err)
	}
	body, err := protocol.ParseError(m)
	if err != nil || body.Code != protocol.CodeResumeRejected {
		t.Fatalf("got %+v (%v), want resume_rejected", m, err)
	}
	details, _ := body.Details.(map[string]any)
	if need, _ := details["max_frame"].(uint64); need <= wire.MinFrameLimit {
		t.Fatalf("details %+v, want the max_frame the held message needs", body.Details)
	}

	if _, err := c.Resume(ctx); err != nil {
		t.Fatalf("resume with the default frame limit: %v", err)
	}
	got, err := c.NextSession(ctx)
	if b, _ := got.Body.([]byte); err != nil || got.Name != "big" || !bytes.Equal(b, big) {
		t.Fatalf("held message after resume: %v", err)
	}
}

// TestTooLargeReplyBecomesError checks that a reply too large to send
// reaches the client as an error that answers its request.
func TestTooLargeReplyBecomesError(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.ReplayBytes = 8 << 10 })
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	id, err := c.Request(ctx, roomTarget, "echo", bytes.Repeat([]byte("y"), 10_000))
	if err != nil {
		t.Fatal(err)
	}
	m, err := c.NextSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	body, err := protocol.ParseError(m)
	if err != nil || m.ReplyTo != id || body.Code != protocol.CodeInternal {
		t.Fatalf("got %+v (%v), want an error answering request %d", m, err, id)
	}
	if reply := call(t, c, "echo", "small"); reply.Body != "small" {
		t.Fatalf("the session stopped working: %+v", reply)
	}
}

// TestReplayBytesEndSession checks that a session whose unacknowledged
// messages pass the byte limit ends, as one past the message limit does.
func TestReplayBytesEndSession(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.ReplayBytes = 8 << 10 })
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	chunk := bytes.Repeat([]byte("z"), 3000)
	for range 3 {
		e.pushFromRoom(t, c.Session(), "flood", chunk)
	}
	for {
		m, err := c.Next(ctx)
		if err != nil {
			t.Fatalf("no bye before the connection closed: %v", err)
		}
		if m.Kind == protocol.KindBye {
			bye, err := protocol.ParseBye(m)
			if err != nil || bye.Resume || bye.Reason != "overflow" {
				t.Fatalf("got %+v (%v), want a final bye", bye, err)
			}
			return
		}
	}
}

// TestTokenTouchIsRateLimited checks that a busy connection resets its
// token's time to live at most once per heartbeat interval.
func TestTokenTouchIsRateLimited(t *testing.T) {
	s := &session{srv: &Server{cfg: Config{Heartbeat: time.Second}}}
	now := time.Now()
	if !s.touchDue(now) {
		t.Fatal("the first touch was skipped")
	}
	for _, d := range []time.Duration{0, time.Millisecond, 999 * time.Millisecond} {
		if s.touchDue(now.Add(d)) {
			t.Fatalf("touched again %v later", d)
		}
	}
	if !s.touchDue(now.Add(time.Second)) {
		t.Fatal("no touch after a heartbeat interval")
	}
}

// TestSessionStateRoundTrip checks the saved state encoding.
func TestSessionStateRoundTrip(t *testing.T) {
	st := sessionState{lastSent: 9, lastRecv: 4, held: [][]byte{{1}, {2, 3}}}
	b, err := st.marshal()
	if err != nil {
		t.Fatal(err)
	}
	got, err := unmarshalState(b)
	if err != nil {
		t.Fatal(err)
	}
	if got.lastSent != 9 || got.lastRecv != 4 || len(got.held) != 2 || !bytes.Equal(got.held[1], []byte{2, 3}) {
		t.Fatalf("round trip: %+v", got)
	}
	if _, err := unmarshalState([]byte{wire.TagNull}); err == nil {
		t.Fatal("accepted state that is not a map")
	}
	bad, _ := wire.Marshal(map[string]any{"version": uint64(stateVersion), "last_sent": uint64(1), "last_recv": uint64(0), "held": []any{[]byte{1}, []byte{2}}})
	if _, err := unmarshalState(bad); err == nil {
		t.Fatal("accepted more held messages than were sent")
	}
}

// TestUndeliveredMessageBecomesError sends one-way messages to a room that
// stops reading. The message that cannot be delivered within the write
// timeout comes back as an unsolicited error.
func TestUndeliveredMessageBecomesError(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.WriteTimeout = 200 * time.Millisecond })
	ctx := testContext(t)
	stuck := protocol.Target{Type: protocol.TargetRoom, ID: 2}
	sub, err := e.bus.Subscribe(bus.Room(stuck.ID), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)

	c := connect(t, testclient.TCP(e.tcp))
	for range 2 { // the first fills the room's buffer
		if _, err := c.Message(ctx, stuck, "move", nil); err != nil {
			t.Fatal(err)
		}
	}
	m, err := c.NextSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	body, err := protocol.ParseError(m)
	if err != nil || body.Code != protocol.CodeInternal || m.ReplyTo != 0 || m.ID == 0 || m.Target != stuck {
		t.Fatalf("got %+v (%v), want an unsolicited internal error", m, err)
	}
}
