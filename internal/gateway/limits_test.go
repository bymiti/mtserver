package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"weak"

	"github.com/coder/websocket"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/testclient"
	"github.com/bymiti/mtserver/internal/transport"
	"github.com/bymiti/mtserver/pkg/wire"
)

// held returns how many messages and bytes session id holds for replay.
func (e *env) held(t *testing.T, id string) (messages, size int) {
	t.Helper()
	ss := e.srv.lookupSession(id)
	if ss == nil {
		t.Fatalf("session %s is not live", id)
	}
	ss.mu.Lock()
	defer ss.mu.Unlock()
	return len(ss.unacked), ss.heldBytes
}

// pushState sends an unreliable message from the echo room to a session,
// again while the session's bus buffer is full.
func (e *env) pushState(t *testing.T, session, name string, body any) {
	t.Helper()
	m := protocol.Message{Kind: protocol.KindMessage, Name: name, Body: body}
	eventually(t, "space in the session's buffer", func() bool {
		err := e.router.ToClientUnreliable(bus.Room(testRoom), session, m)
		if err != nil && !errors.Is(err, bus.ErrDropped) {
			t.Fatal(err)
		}
		return err == nil
	})
}

// TestRelayFloodLeavesSessionLive floods a victim with far more messages
// from another client than a session may hold. Whether the victim answers
// pings, ignores them or is away, it keeps its session and still gets what
// the server sends it.
func TestRelayFloodLeavesSessionLive(t *testing.T) {
	const relays = 20_000
	flood := func(t *testing.T, e *env, session string) {
		t.Helper()
		names := []string{contract.ClientUserMessage, contract.ClientRoomMessage,
			contract.ClientRoomVarsChanged, contract.ClientUserVarsChanged}
		for i := range relays {
			e.pushFromRoom(t, session, names[i%len(names)], "spam")
		}
		e.pushFromRoom(t, session, "from_the_game", nil)
	}
	// readToEnd reads until the message sent after the flood and returns
	// how many of the flood's messages came before it.
	readToEnd := func(c *testclient.Client) (int, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for n := 0; ; n++ {
			m, err := c.NextSession(ctx)
			if err != nil || m.Name == "from_the_game" {
				return n, err
			}
		}
	}

	t.Run("attached", func(t *testing.T) {
		e := newEnv(t, nil)
		c := connect(t, testclient.TCP(e.tcp))
		done := make(chan error, 1)
		go func() {
			_, err := readToEnd(c)
			done <- err
		}()
		flood(t, e, c.Session())
		if err := <-done; err != nil {
			t.Fatalf("the victim lost its connection: %v", err)
		}
		if reply := call(t, c, "echo", "alive"); reply.Body != "alive" {
			t.Fatalf("reply after the flood: %+v", reply)
		}
	})

	t.Run("not answering pings", func(t *testing.T) {
		e := newEnv(t, nil)
		conn, session := rawSession(t, testclient.TCP(e.tcp))
		flood(t, e, session)
		readUntil(t, conn, func(m protocol.Message) bool { return m.Name == "from_the_game" })
		if !e.srv.SessionLive(session) {
			t.Fatal("the session ended")
		}
	})

	t.Run("detached", func(t *testing.T) {
		e := newEnv(t, nil)
		c := connect(t, testclient.TCP(e.tcp))
		_ = c.Drop()
		e.waitDetached(t, c.Session())
		flood(t, e, c.Session())
		if _, err := c.Resume(testContext(t)); err != nil {
			t.Fatalf("resume after the flood: %v", err)
		}
		got, err := readToEnd(c)
		if err != nil {
			t.Fatal(err)
		}
		if want := DefaultReplayLimit/2 + 1; got != want {
			t.Fatalf("%d relayed messages were kept, want %d", got, want)
		}
		if reply := call(t, c, "echo", "alive"); reply.Body != "alive" {
			t.Fatalf("reply after the flood: %+v", reply)
		}
	})
}

// TestLargeDroppableMessageLeavesSessionLive sends a session that holds
// less than half of its limit one message that does not fit in the rest.
// A message from another client and an unreliable one are dropped.
func TestLargeDroppableMessageLeavesSessionLive(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.ReplayBytes = 20_000 })
	conn, session := rawSession(t, testclient.TCP(e.tcp))
	e.pushFromRoom(t, session, "data", make([]byte, 8_000))
	e.pushFromRoom(t, session, contract.ClientUserMessage, make([]byte, 15_000))
	e.pushState(t, session, "state", make([]byte, 15_000))
	e.pushFromRoom(t, session, "after", nil)
	var names []string
	for len(names) < 2 {
		m := readRaw(t, conn)
		if !m.Kind.Control() {
			names = append(names, m.Name)
		}
	}
	if names[0] != "data" || names[1] != "after" {
		t.Fatalf("got %q, want data and after", names)
	}
}

// TestUnreadStateIsDropped sends unreliable messages to sessions without a
// UDP binding. A client that is away gets none of them after its resume,
// and one that does not acknowledge keeps its session and gets fresh ones
// once it has caught up.
func TestUnreadStateIsDropped(t *testing.T) {
	t.Run("detached", func(t *testing.T) {
		e := newEnv(t, nil)
		c := connect(t, testclient.WebSocket(e.ws))
		_ = c.Drop()
		e.waitDetached(t, c.Session())
		for i := range uint64(50) {
			e.pushState(t, c.Session(), "state", i)
		}
		e.pushFromRoom(t, c.Session(), "reliable", nil)
		ctx := testContext(t)
		if _, err := c.Resume(ctx); err != nil {
			t.Fatal(err)
		}
		if m, err := c.NextSession(ctx); err != nil || m.Name != "reliable" || m.ID != 1 {
			t.Fatalf("first message after the resume: %+v, %v", m, err)
		}
	})

	for name, tc := range map[string]struct {
		body []byte
		want int // messages kept
	}{
		"behind by messages": {nil, behindMessages},
		"behind by bytes":    {make([]byte, behindBytes/8), 8},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, nil)
			c := connect(t, testclient.WebSocket(e.ws))
			for range 2 * DefaultReplayLimit {
				e.pushState(t, c.Session(), "state", tc.body)
			}
			e.pushFromRoom(t, c.Session(), "reliable", nil)
			ctx := testContext(t)
			got := 0
			for {
				m, err := c.NextSession(ctx) // answers the server's ping on the way
				if err != nil {
					t.Fatalf("after %d messages: %v", got, err)
				}
				if m.Name == "reliable" {
					break
				}
				got++
			}
			if got != tc.want {
				t.Errorf("%d unreliable messages were kept, want %d", got, tc.want)
			}
			if err := c.Ping(ctx); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the client to catch up", func() bool {
				n, _ := e.held(t, c.Session())
				return n == 0
			})
			e.pushState(t, c.Session(), "fresh", nil)
			if m, err := c.NextSession(ctx); err != nil || m.Name != "fresh" {
				t.Fatalf("after catching up: %+v, %v", m, err)
			}
		})
	}
}

// TestEarlyPing checks that the server asks for an acknowledgement long
// before the client's heartbeat once a session holds many messages or
// bytes, and has one such ping under way at most.
func TestEarlyPing(t *testing.T) {
	for name, tc := range map[string]struct {
		messages int
		body     []byte
	}{
		"messages": {askAckMessages, nil},
		"bytes":    {4, make([]byte, askAckBytes/4)},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, nil)
			c := connect(t, testclient.TCP(e.tcp))
			call(t, c, "echo", nil) // the server has received one message
			for range tc.messages {
				e.pushFromRoom(t, c.Session(), "news", tc.body)
			}
			pinged := make(chan protocol.Message, 1)
			done := make(chan struct{})
			go func() { // reads, and answers pings, until the connection drops
				defer close(done)
				for {
					m, err := c.Next(context.Background())
					if err != nil {
						return
					}
					if m.Kind == protocol.KindPing {
						select {
						case pinged <- m:
						default:
						}
					}
				}
			}()
			defer func() { <-done }()
			defer func() { _ = c.Drop() }()
			select {
			case m := <-pinged:
				if hb, err := protocol.ParseHeartbeat(m); err != nil || hb.LastReceived != 1 {
					t.Fatalf("ping %+v (%v), want last_received 1", m, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no ping came")
			}
			eventually(t, "the pong to acknowledge the messages", func() bool {
				n, size := e.held(t, c.Session())
				return n < askAckMessages && size < askAckBytes
			})
		})
	}

	t.Run("one at a time", func(t *testing.T) {
		e := newEnv(t, nil)
		conn, session := rawSession(t, testclient.TCP(e.tcp))
		for range askAckMessages {
			e.pushFromRoom(t, session, "news", nil)
		}
		readUntil(t, conn, func(m protocol.Message) bool { return m.Kind == protocol.KindPing })
		for i := range 20 {
			e.pushFromRoom(t, session, "more", uint64(i))
			for {
				m := readRaw(t, conn)
				if m.Kind == protocol.KindPing {
					t.Fatal("a second ping came before the first was answered")
				}
				if m.Body == uint64(i) {
					break
				}
			}
		}
		// An answer that acknowledges nothing has the server ask again.
		sendRaw(t, conn, protocol.Heartbeat{}.Pong())
		if m := readRaw(t, conn); m.Kind != protocol.KindPing {
			t.Fatalf("got %+v, want another ping", m)
		}
	})
}

// TestReplayMemoryEndsLargestFirst fills the memory all sessions share. The
// sessions holding the most end first, whether their client is connected or
// not, and only as many as it takes, so clients that never acknowledge do
// not end the session of one that is away and holds little.
func TestReplayMemoryEndsLargestFirst(t *testing.T) {
	const kb = 1000
	ended := make(chan string, 8)
	e := newEnv(t, func(c *Config) {
		c.ReplayMemory = 100 * kb // sessions end until less than 90 KB is held
		c.SessionEnded = func(id string) { ended <- id }
	})
	ctx := testContext(t)
	push := func(session string, size int) {
		t.Helper()
		e.pushFromRoom(t, session, "data", make([]byte, size))
	}
	settled := func(want int64) {
		t.Helper()
		eventually(t, fmt.Sprintf("about %d bytes to be held", want), func() bool {
			got := e.srv.replayHeld.Load()
			return got >= want && got < want+kb
		})
	}
	wantEnded := func(id string) {
		t.Helper()
		select {
		case got := <-ended:
			if got != id {
				t.Fatalf("session %s ended, want %s", got, id)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no session ended")
		}
	}

	small, big := connect(t, testclient.TCP(e.tcp)), connect(t, testclient.TCP(e.tcp))
	for _, c := range []*testclient.Client{small, big} {
		_ = c.Drop()
		e.waitDetached(t, c.Session())
	}
	// These two never answer, so they keep all they are sent.
	firstConn, first := rawSession(t, testclient.TCP(e.tcp))
	_, second := rawSession(t, testclient.TCP(e.tcp))

	push(small.Session(), 10*kb)
	push(big.Session(), 30*kb)
	push(first, 40*kb)
	settled(80 * kb)
	push(second, 25*kb) // 105 KB: the connected one that holds the most goes
	wantEnded(first)
	settled(65 * kb)
	readOverflow(t, firstConn)
	push(big.Session(), 40*kb) // 105 KB: now the detached one holds the most
	wantEnded(big.Session())
	settled(35 * kb)

	_, err := big.Resume(ctx)
	wantRejected(t, err, protocol.CodeResumeRejected)
	if !e.srv.SessionLive(second) {
		t.Fatal("a session ended that did not have to")
	}
	if _, err := small.Resume(ctx); err != nil {
		t.Fatalf("the client that was away and held little: %v", err)
	}
	select {
	case id := <-ended:
		t.Fatalf("session %s ended too", id)
	default:
	}
}

// TestMessageBeforeOverflowBye has a client send a message after the server
// has marked its session as ended and before the bye is on its way. The
// connection stays open for the bye, so the client learns why it ends.
func TestMessageBeforeOverflowBye(t *testing.T) {
	e := newEnv(t, nil)
	conn, session := rawSession(t, testclient.TCP(e.tcp))
	ss := e.srv.lookupSession(session)
	c, ok := ss.markEnded(nil)
	if !ok {
		t.Fatal("the session had ended already")
	}
	sendRaw(t, conn, protocol.Message{Kind: protocol.KindMessage, ID: 1, Target: roomTarget, Name: "move"})
	sendRaw(t, conn, protocol.Heartbeat{}.Ping())
	select {
	case <-c.ctx.Done():
	case <-time.After(200 * time.Millisecond): // the server reads both
	}
	ss.finishEnd(c, "overflow")
	readOverflow(t, conn)
}

// TestReplayMemoryAccounting checks that the shared total follows what
// sessions hold through acknowledgement, restore, resume and end.
func TestReplayMemoryAccounting(t *testing.T) {
	first := newEnv(t, nil)
	next := newEnv(t, nil)
	ctx := testContext(t)
	c := connect(t, testclient.TCP(first.tcp))
	first.pushFromRoom(t, c.Session(), "data", make([]byte, 5000))
	if _, err := c.NextSession(ctx); err != nil {
		t.Fatal(err)
	}
	if got := first.srv.replayHeld.Load(); got < 5000 {
		t.Fatalf("%d bytes held, want over 5000", got)
	}
	_ = c.Drop()
	first.stop()
	if got := first.srv.replayHeld.Load(); got != 0 {
		t.Fatalf("a stopped server counts %d bytes", got)
	}
	next.srv.Restore(first.srv.SavedSessions())
	if got := next.srv.replayHeld.Load(); got < 5000 {
		t.Fatalf("%d bytes held after the restore, want over 5000", got)
	}
	if _, err := c.ResumeOn(ctx, testclient.TCP(next.tcp)); err != nil { // acknowledges
		t.Fatal(err)
	}
	if got := next.srv.replayHeld.Load(); got != 0 {
		t.Fatalf("%d bytes held after the resume, want 0", got)
	}
	next.pushFromRoom(t, c.Session(), "data", make([]byte, 5000))
	if _, err := c.NextSession(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Bye(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the ended session's bytes to be given back", func() bool {
		return next.srv.replayHeld.Load() == 0
	})
}

// TestAcknowledgedMessagesAreFreed checks that a session lets go of the
// memory of what its client has acknowledged, which no longer counts
// towards what the server may hold.
func TestAcknowledgedMessagesAreFreed(t *testing.T) {
	e := newEnv(t, nil)
	c := connect(t, testclient.TCP(e.tcp))
	ctx := testContext(t)
	const n = 4
	for range n {
		e.pushFromRoom(t, c.Session(), "data", make([]byte, 5000))
	}
	for range n {
		if _, err := c.NextSession(ctx); err != nil {
			t.Fatal(err)
		}
	}
	ss := e.srv.lookupSession(c.Session())
	var payloads []weak.Pointer[byte]
	ss.mu.Lock()
	for _, m := range ss.unacked {
		payloads = append(payloads, weak.Make(&m.payload[0]))
	}
	ss.mu.Unlock()
	if len(payloads) != n {
		t.Fatalf("%d messages held, want %d", len(payloads), n)
	}
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the acknowledged payloads to be freed", func() bool {
		runtime.GC()
		for _, p := range payloads {
			if p.Value() != nil {
				return false
			}
		}
		return true
	})
}

// TestMessagePace sends faster than the server allows. The server slows
// down and takes every message, and a close does not wait for the pace.
func TestMessagePace(t *testing.T) {
	t.Run("nothing is lost", func(t *testing.T) {
		e := newEnv(t, func(c *Config) { c.MessageRate = 100 }) // a burst of 200
		room := e.subscribeRoom(t, udpRoom)
		c := connect(t, testclient.TCP(e.tcp))
		ctx := testContext(t)
		const n = 300
		start := time.Now()
		for i := range uint64(n) {
			if _, err := c.Message(ctx, udpRoomTarget, "move", i); err != nil {
				t.Fatal(err)
			}
		}
		for i := range uint64(n) {
			if m := expectEnvelope(t, room).Message; m.Body != i {
				t.Fatalf("message %d: %+v", i, m)
			}
		}
		if took := time.Since(start); took < 900*time.Millisecond {
			t.Fatalf("300 messages took %v, want about a second", took)
		}
	})

	t.Run("pings count", func(t *testing.T) {
		e := newEnv(t, func(c *Config) { c.MessageRate = 100 })
		c := connect(t, testclient.TCP(e.tcp))
		start := time.Now()
		for range 250 {
			if err := c.Ping(testContext(t)); err != nil {
				t.Fatal(err)
			}
		}
		call(t, c, "echo", nil)
		if took := time.Since(start); took < 450*time.Millisecond {
			t.Fatalf("a call after 250 pings took %v, want about half a second", took)
		}
	})

	t.Run("close interrupts the wait", func(t *testing.T) {
		first := newEnv(t, func(c *Config) {
			c.ByteRate = 100 // a burst of one full frame, 64 KiB
			c.ShutdownTimeout = 30 * time.Second
		})
		next := newEnv(t, nil)
		c := connect(t, testclient.TCP(first.tcp))
		ctx := testContext(t)
		// The first request fits the burst; the second has minutes to wait.
		const n = 3
		for i := range byte(n) {
			if _, err := c.Request(ctx, roomTarget, "echo", bytes.Repeat([]byte{i}, 40_000)); err != nil {
				t.Fatal(err)
			}
		}
		wantAnswer := func(i byte) {
			t.Helper()
			m, err := c.NextSession(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if b, _ := m.Body.([]byte); m.Kind != protocol.KindReply || len(b) != 40_000 || b[0] != i {
				t.Fatalf("got a %s that answers %d, want the answer to request %d", m.Kind, m.ReplyTo, i+1)
			}
		}
		wantAnswer(0)
		time.Sleep(50 * time.Millisecond) // the server reads the second one
		start := time.Now()
		first.stop()
		if took := time.Since(start); took > 5*time.Second {
			t.Fatalf("the shutdown took %v", took)
		}
		if m, err := c.NextSession(ctx); err != nil || m.Kind != protocol.KindBye {
			t.Fatalf("got %+v (%v), want a bye", m, err)
		}
		resumed, err := c.ResumeOn(ctx, testclient.TCP(next.tcp))
		if err != nil {
			t.Fatal(err)
		}
		if resumed.LastReceived != 1 {
			t.Fatalf("server last received %d, want 1: a waiting message was counted", resumed.LastReceived)
		}
		wantAnswer(1)
		wantAnswer(2)
	})
}

// TestPacer checks the allowance with a clock of its own.
func TestPacer(t *testing.T) {
	now := time.Now()
	p := Config{ByteRate: 1000, MaxFrame: 5000}.newPacer() // a burst of 5000, one frame
	if wait := p.take(now, 5000); wait != 0 {
		t.Fatalf("a full frame waits %v", wait)
	}
	if wait := p.take(now, 500); wait != 500*time.Millisecond {
		t.Fatalf("500 bytes past the burst wait %v, want 500ms", wait)
	}
	now = now.Add(time.Hour)
	if !p.allow(now, 5000) || p.allow(now, 1) {
		t.Fatal("an hour of quiet earned something other than one burst")
	}
	if !p.allow(now.Add(time.Second), 1000) {
		t.Fatal("a second did not earn a second's allowance")
	}
	unlimited := Config{MessageRate: -1, ByteRate: -1}.newPacer()
	for range 10_000 {
		if unlimited.take(now, 1<<20) != 0 || !unlimited.allow(now, 1<<20) {
			t.Fatal("a pacer that is turned off holds messages back")
		}
	}
}

// TestDatagramsPastTheRateAreDropped sends datagrams faster than allowed.
// Those past the burst are dropped, and binding again earns no new burst.
func TestDatagramsPastTheRateAreDropped(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MessageRate = 5 }) // a burst of 10
	room := e.subscribeRoom(t, udpRoom)
	c := connect(t, testclient.TCP(e.tcp))
	var got atomic.Int32
	var wg sync.WaitGroup
	wg.Go(func() {
		for range room.C() {
			got.Add(1)
		}
	})
	defer wg.Wait()
	defer room.Close()
	start := time.Now()
	for range 4 {
		u, err := c.BindUDP(testContext(t), e.udpHost)
		if err != nil {
			t.Fatal(err)
		}
		for range 50 {
			if err := u.Send(udpRoomTarget, "move", nil); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(50 * time.Millisecond) // the server reads them all
		_ = u.Close()
	}
	allowed := 10 + int32(5*time.Since(start).Seconds()) + 1
	if n := got.Load(); n < 5 || n > allowed {
		t.Fatalf("%d of 200 datagrams reached the room, want 5 to %d", n, allowed)
	}
}

// httpGet answers a plain GET on the WebSocket listener.
func (e *env) httpGet(t *testing.T, path string) (int, string) {
	t.Helper()
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	req, err := http.NewRequestWithContext(testContext(t), http.MethodGet, "http"+strings.TrimPrefix(e.ws, "ws")+path, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

// upgrade tries a WebSocket upgrade that must be refused, from a page of
// origin unless that is empty, and returns the HTTP status.
func (e *env) upgrade(t *testing.T, origin string) int {
	t.Helper()
	tr := &http.Transport{}
	defer tr.CloseIdleConnections()
	opts := &websocket.DialOptions{HTTPClient: &http.Client{Transport: tr}, HTTPHeader: http.Header{}}
	if origin != "" {
		opts.HTTPHeader.Set("Origin", origin)
	}
	c, resp, err := websocket.Dial(testContext(t), e.ws, opts)
	if err == nil {
		_ = c.CloseNow()
		t.Fatal("the upgrade was accepted")
	}
	if resp == nil {
		t.Fatalf("no HTTP answer: %v", err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func dialTCP(t *testing.T, addr string) net.Conn {
	t.Helper()
	var d net.Dialer
	c, err := d.DialContext(testContext(t), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// closedWithin reads c to its end and reports whether the server closed it
// before d passed.
func closedWithin(t *testing.T, c net.Conn, d time.Duration) bool {
	t.Helper()
	if err := c.SetReadDeadline(time.Now().Add(d)); err != nil {
		t.Fatal(err)
	}
	_, err := io.Copy(io.Discard, c)
	var ne net.Error
	return !errors.As(err, &ne) || !ne.Timeout()
}

func TestConnAndSessionCaps(t *testing.T) {
	t.Run("connections", func(t *testing.T) {
		e := newEnv(t, func(c *Config) { c.MaxConns = 2 })
		tcp := connect(t, testclient.TCP(e.tcp))
		ws := connect(t, testclient.WebSocket(e.ws))

		if !closedWithin(t, dialTCP(t, e.tcp), 2*time.Second) {
			t.Error("a TCP connection over the limit stayed open")
		}
		if status := e.upgrade(t, ""); status != http.StatusServiceUnavailable {
			t.Errorf("an upgrade over the limit got status %d, want 503", status)
		}
		if status, _ := e.httpGet(t, "healthz"); status != http.StatusOK {
			t.Errorf("a full server answers its health check with %d", status)
		}
		call(t, tcp, "echo", nil)
		call(t, ws, "echo", nil)

		// A closed connection gives its place back, on either transport.
		_ = ws.Drop()
		eventually(t, "a place to be free", func() bool {
			c, err := testclient.Connect(testContext(t), testclient.TCP(e.tcp))
			if err != nil {
				return false
			}
			t.Cleanup(func() { _ = c.Drop() })
			return true
		})
	})

	t.Run("raw HTTP connections", func(t *testing.T) {
		e := newEnv(t, func(c *Config) { c.MaxConns = 1 })
		addr := strings.Trim(strings.TrimPrefix(e.ws, "ws://"), "/")
		conns := make([]net.Conn, 1+spareHTTPConns)
		for i := range conns {
			conns[i] = dialTCP(t, addr)
		}
		if !closedWithin(t, dialTCP(t, addr), 2*time.Second) {
			t.Fatal("a raw connection over the limit stayed open")
		}
		if closedWithin(t, conns[len(conns)-1], 100*time.Millisecond) {
			t.Fatal("a raw connection within the limit was closed")
		}
		_ = conns[0].Close()
		eventually(t, "a place to be free", func() bool {
			return !closedWithin(t, dialTCP(t, addr), 100*time.Millisecond)
		})
	})

	t.Run("sessions", func(t *testing.T) {
		first := newEnv(t, func(c *Config) { c.MaxSessions = 1 })
		next := newEnv(t, func(c *Config) { c.MaxSessions = 1 })
		ctx := testContext(t)
		c := connect(t, testclient.TCP(first.tcp))
		other := connect(t, testclient.TCP(next.tcp))
		_ = c.Drop()
		first.waitDetached(t, c.Session()) // a detached session still counts

		conn := rawConn(t, testclient.TCP(first.tcp))
		hello, err := protocol.Hello{Versions: protocol.SupportedVersions, MaxFrame: wire.MinFrameLimit}.Message()
		if err != nil {
			t.Fatal(err)
		}
		sendRaw(t, conn, hello)
		readFatal(t, conn, protocol.CodeRateLimited)
		if _, err := c.Resume(ctx); err != nil {
			t.Fatalf("resume on a full server: %v", err)
		}

		// A server that is full still takes over saved sessions.
		first.stop()
		next.srv.Restore(first.srv.SavedSessions())
		if _, err := c.ResumeOn(ctx, testclient.TCP(next.tcp)); err != nil {
			t.Fatalf("resume of a restored session on a full server: %v", err)
		}
		for _, c := range []*testclient.Client{c, other} {
			if err := c.Bye(ctx); err != nil {
				t.Fatal(err)
			}
		}
		eventually(t, "both sessions to end", func() bool { return len(next.srv.Sessions()) == 0 })
		connect(t, testclient.TCP(next.tcp))
	})
}

// flakyListener fails its first accepts with err.
type flakyListener struct {
	net.Listener
	err      error
	failures atomic.Int32
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if l.failures.Add(-1) >= 0 {
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: l.err}
	}
	return l.Listener.Accept()
}

// TestAcceptErrorsKeepServing has both listeners fail for want of
// descriptors or memory; the server keeps serving.
func TestAcceptErrorsKeepServing(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.EMFILE, syscall.ENOBUFS} {
		t.Run(errno.Error(), func(t *testing.T) {
			e := newEnvOn(t, nil, false, func(ln net.Listener) net.Listener {
				l := &flakyListener{Listener: ln, err: errno}
				l.failures.Store(2)
				return l
			})
			for name, dial := range e.dialers() {
				if reply := call(t, connect(t, dial), "echo", name); reply.Body != name {
					t.Fatalf("%s: %+v", name, reply)
				}
			}
		})
	}
}

// TestPlainHTTPConnectionsClose leaves plain HTTP connections open on the
// WebSocket listener. The server closes them, while a connection upgraded
// to a WebSocket stays.
func TestPlainHTTPConnectionsClose(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.HandshakeTimeout = 300 * time.Millisecond })
	addr := strings.Trim(strings.TrimPrefix(e.ws, "ws://"), "/")
	ws := connect(t, testclient.WebSocket(e.ws))
	for name, request := range map[string]string{
		"kept alive":  "GET / HTTP/1.1\r\nHost: x\r\n\r\n",
		"unsent body": "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\n",
		"silent":      "",
	} {
		t.Run(name, func(t *testing.T) {
			c := dialTCP(t, addr)
			if _, err := io.WriteString(c, request); err != nil {
				t.Fatal(err)
			}
			if !closedWithin(t, c, 3*time.Second) {
				t.Fatal("the connection stayed open")
			}
		})
	}
	time.Sleep(2 * e.srv.cfg.HandshakeTimeout)
	if reply := call(t, ws, "echo", "still"); reply.Body != "still" {
		t.Fatalf("the WebSocket connection: %+v", reply)
	}
}

func TestHealthz(t *testing.T) {
	e := newEnv(t, nil)
	if status, body := e.httpGet(t, "healthz"); status != http.StatusOK || body != "ok\n" {
		t.Fatalf("health check: %d %q", status, body)
	}
	if status, _ := e.httpGet(t, "other"); status != http.StatusUpgradeRequired {
		t.Fatalf("a plain request elsewhere: %d, want 426", status)
	}
	// With an upgrade, the path is a WebSocket endpoint like any other.
	call(t, connect(t, testclient.WebSocket(e.ws+"healthz")), "echo", nil)

	e.srv.Hold()
	if status, _ := e.httpGet(t, "healthz"); status != http.StatusServiceUnavailable {
		t.Fatalf("health check while held: %d, want 503", status)
	}

	closing := newEnv(t, nil)
	closing.stop()
	rec := httptest.NewRecorder()
	closing.srv.serveHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", http.NoBody))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("health check while closing: %d, want 503", rec.Code)
	}
}

// TestRefusedOriginIsLogged checks that the operator is told which origin
// to allow, once for many refusals.
func TestRefusedOriginIsLogged(t *testing.T) {
	var logged bytes.Buffer // the handler locks its writes; read after stop
	e := newEnv(t, func(c *Config) {
		c.Logger = slog.New(slog.NewTextHandler(&logged, nil))
		c.WebSocketOrigins = []string{"localhost:*"}
	})
	for range 3 {
		if status := e.upgrade(t, "https://game.example.com"); status != http.StatusForbidden {
			t.Fatalf("status %d, want 403", status)
		}
	}
	e.stop()
	lines := slices.DeleteFunc(strings.Split(logged.String(), "\n"), func(l string) bool {
		return !strings.Contains(l, "MTSERVER_WS_ORIGINS")
	})
	if len(lines) != 1 || !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], "https://game.example.com") {
		t.Fatalf("log lines %q, want one warning that names the origin", lines)
	}
}

// TestFirstMessageLimit sends first messages on either side of the limit,
// which is lower than the one the welcome then announces.
func TestFirstMessageLimit(t *testing.T) {
	e := newEnv(t, nil)
	hello := func(t *testing.T, size int) protocol.Message {
		t.Helper()
		m, err := protocol.Hello{Versions: protocol.SupportedVersions, MaxFrame: wire.MinFrameLimit}.Message()
		if err != nil {
			t.Fatal(err)
		}
		body := m.Body.(map[string]any)
		body["zz"] = []byte{}
		p, err := m.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		body["zz"] = make([]byte, size-len(p)-1) // the length takes a second byte
		if p, err = m.Marshal(); err != nil || len(p) != size {
			t.Fatalf("built a hello of %d bytes (%v), want %d", len(p), err, size)
		}
		return m
	}
	for name, dial := range e.dialers() {
		t.Run(name, func(t *testing.T) {
			conn := rawConn(t, dial)
			sendRaw(t, conn, hello(t, maxFirstMessage))
			w, err := protocol.ParseWelcome(readRaw(t, conn))
			if err != nil {
				t.Fatal(err)
			}
			if w.MaxFrame != DefaultMaxFrame {
				t.Fatalf("max_frame = %d, want %d", w.MaxFrame, DefaultMaxFrame)
			}
		})
	}
	t.Run("too large over tcp", func(t *testing.T) {
		c := dialTCP(t, e.tcp)
		// Only the header: the server must not wait for the rest.
		if _, err := c.Write(wire.AppendFrame(nil, make([]byte, maxFirstMessage+1), 0)[:wire.HeaderSize]); err != nil {
			t.Fatal(err)
		}
		readFatal(t, transport.NewStream(c), protocol.CodeFrameTooLarge)
	})
	t.Run("too large over websocket", func(t *testing.T) {
		conn := rawConn(t, testclient.WebSocket(e.ws))
		start := time.Now()
		sendRaw(t, conn, hello(t, maxFirstMessage+1))
		_, err := conn.Read(testContext(t))
		if status := websocket.CloseStatus(err); status != websocket.StatusMessageTooBig {
			t.Fatalf("got %v, want close status 1009", err)
		}
		if took := time.Since(start); took > 2*time.Second {
			t.Fatalf("the close took %v", took)
		}
	})
}

// TestOversizeWebSocketMessage checks that a WebSocket message over the
// reader's limit reads as a frame that is too large, as it does over TCP.
func TestOversizeWebSocketMessage(t *testing.T) {
	e := newEnv(t, nil)
	conn, session := rawSession(t, testclient.WebSocket(e.ws))
	conn.SetLimits(wire.MinFrameLimit, wire.DefaultMaxFrame)
	e.pushFromRoom(t, session, "big", make([]byte, 2*wire.MinFrameLimit))
	if _, err := conn.Read(testContext(t)); !errors.Is(err, wire.ErrFrameTooLarge) {
		t.Fatalf("read: %v, want wire.ErrFrameTooLarge", err)
	}
}

// stuckRoom subscribes a room that never reads, with space for one
// message, and returns its target.
func (e *env) stuckRoom(t *testing.T) protocol.Target {
	t.Helper()
	target := protocol.Target{Type: protocol.TargetRoom, ID: 3}
	sub, err := e.bus.Subscribe(bus.Room(target.ID), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	return target
}

// TestBusyRoomAnswersRateLimited sends to a room that stops reading. What
// it has no space for is refused after a short wait: a request with an
// answer, a one-way message with an unsolicited error.
func TestBusyRoomAnswersRateLimited(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.BusyWait = 100 * time.Millisecond })
	stuck := e.stuckRoom(t)
	ctx := testContext(t)
	c := connect(t, testclient.TCP(e.tcp))
	for range 2 { // the first fills the room's buffer
		if _, err := c.Message(ctx, stuck, "move", nil); err != nil {
			t.Fatal(err)
		}
	}
	request, err := c.Request(ctx, stuck, "ask", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, replyTo := range []uint64{0, request} {
		m, err := c.NextSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		body, err := protocol.ParseError(m)
		if err != nil || body.Code != protocol.CodeRateLimited || m.ReplyTo != replyTo || m.ID == 0 || m.Target != stuck {
			t.Fatalf("got %+v (%v), want rate_limited with reply_to %d", m, err, replyTo)
		}
	}
	// The connection goes on.
	if reply := call(t, c, "echo", "next"); reply.Body != "next" {
		t.Fatalf("reply after the refusals: %+v", reply)
	}
}

// TestHoldIsShortWithABusyRoom holds the server while a client's message
// waits for a room that does not read. Hold waits for that message at most
// as long as the room may keep it waiting.
func TestHoldIsShortWithABusyRoom(t *testing.T) {
	e := newEnv(t, nil)
	stuck := e.stuckRoom(t)
	c := connect(t, testclient.TCP(e.tcp))
	for range 5 {
		if _, err := c.Message(testContext(t), stuck, "move", nil); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "a message to wait for the room", func() bool {
		return e.srv.lookupSession(c.Session()).lastReceived() >= 2
	})
	start := time.Now()
	e.srv.Hold()
	if took := time.Since(start); took > DefaultBusyWait+time.Second {
		t.Fatalf("Hold took %v", took)
	}
}
