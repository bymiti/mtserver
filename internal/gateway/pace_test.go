package gateway

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/testclient"
	"github.com/bymiti/mtserver/pkg/wire"
)

// TestChattyClientKeepsUp has a client send four times as fast as allowed
// while it reads everything at once and answers every ping, in a room that
// keeps sending to it. Its acknowledgements wait behind its own messages,
// which must cost it neither its session nor the room's state. The server
// refuses some of its messages instead and says so.
func TestChattyClientKeepsUp(t *testing.T) {
	for name, tc := range map[string]struct {
		limit      int
		body       []byte
		unreliable bool
	}{
		"reliable events":  {limit: 512},
		"unreliable state": {limit: DefaultReplayLimit, body: make([]byte, 4000), unreliable: true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, func(c *Config) { c.MessageRate, c.ReplayLimit = 200, tc.limit })
			room := e.subscribeRoom(t, udpRoom)
			go func() {
				for range room.C() {
				}
			}()
			conn, id := rawSession(t, testclient.TCP(e.tcp))
			var last atomic.Uint64
			var events, refused atomic.Int64
			out := make(chan protocol.Message, 1<<16)
			ended := make(chan string, 1)
			go func() {
				for {
					p, err := conn.Read(context.Background())
					if err != nil {
						ended <- err.Error()
						return
					}
					m, _ := protocol.Unmarshal(p)
					if m.ID != 0 {
						last.Store(m.ID)
					}
					switch m.Kind {
					case protocol.KindPing:
						out <- protocol.Heartbeat{LastReceived: last.Load()}.Pong()
					case protocol.KindMessage:
						events.Add(1)
					case protocol.KindError:
						if eb, err := protocol.ParseError(m); err == nil && eb.Code == protocol.CodeRateLimited {
							refused.Add(1)
						}
					case protocol.KindBye:
						ended <- "a bye"
						return
					}
				}
			}()
			stop, writerDone := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(writerDone)
				for {
					select {
					case m := <-out:
						p, _ := m.Marshal()
						if conn.Write(context.Background(), p) != nil {
							return
						}
					case <-stop:
						return
					}
				}
			}()
			defer func() {
				close(stop)
				_ = conn.Close()
				<-writerDone
			}()

			const seconds, eventRate, perEvent = 5, 200, 4
			tick := time.NewTicker(time.Second / eventRate)
			defer tick.Stop()
			var n uint64
			var before int64
			for i := range seconds * eventRate {
				select {
				case why := <-ended:
					t.Fatalf("the connection ended after %d events: %s", i, why)
				case <-tick.C:
				}
				if i == (seconds-2)*eventRate {
					before = events.Load()
				}
				for range perEvent {
					n++
					out <- protocol.Message{Kind: protocol.KindMessage, ID: n, Target: udpRoomTarget, Name: "move"}
				}
				m := protocol.Message{Kind: protocol.KindMessage, Name: "event", Body: tc.body}
				if tc.unreliable {
					_ = e.router.ToClientUnreliable(bus.Room(testRoom), id, m)
				} else {
					e.pushFromRoom(t, id, m.Name, m.Body)
				}
			}
			if got := events.Load() - before; got < eventRate {
				t.Errorf("the client got %d events in the last 2 seconds, want over %d", got, eventRate)
			}
			if got := refused.Load(); got < 1 || got > seconds+1 {
				t.Errorf("the client was told %d times that messages were refused, want about once a second at most", got)
			}
		})
	}
}

// TestRefusedRequestIsAnswered sends more requests than allowed on a session
// whose replay buffer is filling up. Each gets exactly one answer, whether it
// was passed on or refused.
func TestRefusedRequestIsAnswered(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MessageRate, c.ReplayLimit = 10, 400 })
	conn, _ := rawSession(t, testclient.TCP(e.tcp))
	const n = 300
	start := time.Now()
	go func() {
		for i := range uint64(n) {
			m := protocol.Message{Kind: protocol.KindRequest, ID: i + 1, Target: roomTarget, Name: "echo"}
			p, _ := m.Marshal()
			if conn.Write(context.Background(), p) != nil {
				return
			}
		}
	}()
	sess := e.srv.lookupSession(e.srv.Sessions()[0])
	sess.noteDropped()
	refused := 0
	answered := make(map[uint64]bool)
	for range n {
		m := readUntil(t, conn, func(m protocol.Message) bool { return m.ReplyTo != 0 })
		if m.ReplyTo > n || answered[m.ReplyTo] {
			t.Fatalf("a second answer to request %d, or one to no request", m.ReplyTo)
		}
		answered[m.ReplyTo] = true
		if m.Kind == protocol.KindError {
			refused++
		}
	}
	if refused == 0 {
		t.Fatal("no request was refused")
	}
	// 200 excess messages are free, the rest take their time at 100 a second.
	if took := time.Since(start); took < 500*time.Millisecond {
		t.Fatalf("%d requests took %v: the refused ones have no limit", n, took)
	}
}

// TestShortBurstOfAClientBehind has a client that is behind, and so loses
// unreliable messages, send a burst a little over its allowance, as one does
// that resumes with messages waiting. All it takes is a short wait, so none
// of its requests is refused.
func TestShortBurstOfAClientBehind(t *testing.T) {
	e := newEnv(t, func(c *Config) { c.MessageRate = 100 })
	conn, id := rawSession(t, testclient.TCP(e.tcp))
	for range behindMessages {
		e.pushFromRoom(t, id, "event", nil)
	}
	sess := e.srv.lookupSession(id)
	eventually(t, "the session to be behind", sess.behind)
	m := protocol.Message{Kind: protocol.KindMessage, Name: "state"}
	if err := e.router.ToClientUnreliable(bus.Room(testRoom), id, m); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the state to be dropped", func() bool {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		return sess.dropped
	})
	const n = 240 // 40 over the burst
	go func() {
		for i := range uint64(n) {
			m := protocol.Message{Kind: protocol.KindRequest, ID: i + 1, Target: roomTarget, Name: "echo"}
			p, _ := m.Marshal()
			if conn.Write(context.Background(), p) != nil {
				return
			}
		}
	}()
	for range n {
		m := readUntil(t, conn, func(m protocol.Message) bool { return m.ReplyTo != 0 })
		if m.Kind == protocol.KindError {
			t.Fatalf("request %d was refused: %v", m.ReplyTo, m.Body)
		}
	}
}

// openRaw starts a session on a raw connection, with frames passed through
// wrap, and discards what the server sends.
func openRaw(t *testing.T, addr, preface string, wrap func([]byte) []byte) net.Conn {
	t.Helper()
	var d net.Dialer
	nc, err := d.DialContext(testContext(t), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	hello, err := protocol.Hello{Versions: protocol.SupportedVersions, MaxFrame: wire.DefaultMaxFrame}.Message()
	if err != nil {
		t.Fatal(err)
	}
	p, _ := hello.Marshal()
	if _, err := io.WriteString(nc, preface); err != nil {
		t.Fatal(err)
	}
	if _, err := nc.Write(wrap(wire.AppendFrame(nil, p, 0))); err != nil {
		t.Fatal(err)
	}
	read := make(chan struct{})
	go func() {
		defer close(read)
		_, _ = io.Copy(io.Discard, nc)
	}()
	t.Cleanup(func() {
		_ = nc.Close()
		<-read
	})
	return nc
}

// openRawWebSocket is openRaw over WebSocket.
func openRawWebSocket(t *testing.T, e *env) net.Conn {
	t.Helper()
	addr := strings.TrimSuffix(strings.TrimPrefix(e.ws, "ws://"), "/")
	return openRaw(t, addr, "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n"+
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
		func(b []byte) []byte { return wsFrame(0x82, b) })
}

// wsFrame returns a masked WebSocket frame that starts with byte first and
// has a payload under 64 KiB.
func wsFrame(first byte, payload []byte) []byte {
	b := []byte{first, 0x80 | byte(len(payload))}
	if len(payload) > 125 {
		b = binary.BigEndian.AppendUint16([]byte{first, 0x80 | 126}, uint16(len(payload)))
	}
	return append(append(b, 0, 0, 0, 0), payload...)
}

// TestWebSocketControlFramesCount floods a WebSocket connection with frames
// that carry no message: pings, pongs, and the empty fragments of a
// message that never ends. The server must stop reading them once they are
// over the client's rate.
func TestWebSocketControlFramesCount(t *testing.T) {
	for name, tc := range map[string]struct {
		lead, frame []byte
		byteRate    int
	}{
		"pings":           {nil, wsFrame(0x89, make([]byte, 100)), -1},
		"pongs":           {nil, wsFrame(0x8a, make([]byte, 100)), -1},
		"empty fragments": {wsFrame(0x02, nil), wsFrame(0x00, nil), 64 << 10},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, func(c *Config) { c.ByteRate = tc.byteRate })
			nc := openRawWebSocket(t, e)
			eventually(t, "the session to start", func() bool { return len(e.srv.Sessions()) == 1 })
			if _, err := nc.Write(tc.lead); err != nil {
				t.Fatal(err)
			}
			took := flood(t, nc, bytes.Repeat(tc.frame, 1000), 3*time.Second)
			t.Logf("%d KiB in 3 s", took>>10)
			// Socket buffers take several MiB whatever the server reads.
			if took > 24<<20 {
				t.Errorf("the server took %d MiB in 3 seconds", took>>20)
			}
		})
	}
}

// TestCompressedFramesCountOnTheWire floods a connection with large frames
// that decompress to next to nothing. They cost the client their size on
// the wire, so the server reads no more of them than of plain frames.
func TestCompressedFramesCountOnTheWire(t *testing.T) {
	ping := protocol.Heartbeat{}.Ping()
	payload, err := ping.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	// Thousands of empty stored blocks, then a last one that holds a ping.
	z := bytes.Repeat([]byte{0, 0, 0, 0xff, 0xff}, 12_000)
	z = append(z, 1, byte(len(payload)), 0, ^byte(len(payload)), 0xff)
	z = append(z, payload...)
	frame := wire.AppendFrame(nil, z, wire.FlagDeflate)
	if out, err := wire.ParseFrame(frame, len(z)); err != nil || !bytes.Equal(out, payload) {
		t.Fatalf("the frame holds %x (%v), want a ping", out, err)
	}
	for name, open := range map[string]func(*testing.T, *env) (net.Conn, []byte){
		"tcp": func(t *testing.T, e *env) (net.Conn, []byte) {
			return openRaw(t, e.tcp, "", func(b []byte) []byte { return b }), frame
		},
		"websocket": func(t *testing.T, e *env) (net.Conn, []byte) {
			return openRawWebSocket(t, e), wsFrame(0x82, frame)
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, func(c *Config) { c.MessageRate, c.ByteRate = -1, 64<<10 })
			nc, b := open(t, e)
			took := flood(t, nc, b, 2*time.Second)
			t.Logf("%d KiB in 2 s", took>>10)
			// Socket buffers take several MiB whatever the server reads.
			if took > 12<<20 {
				t.Errorf("the server took %d MiB in 2 seconds", took>>20)
			}
			if len(e.srv.Sessions()) != 1 {
				t.Error("the session ended")
			}
		})
	}
}

// flood writes chunk to nc again and again for d and returns how many bytes
// were taken.
func flood(t *testing.T, nc net.Conn, chunk []byte, d time.Duration) (taken int64) {
	t.Helper()
	if err := nc.SetWriteDeadline(time.Now().Add(d)); err != nil {
		t.Fatal(err)
	}
	for {
		n, err := nc.Write(chunk)
		taken += int64(n)
		if err != nil {
			return taken
		}
	}
}
