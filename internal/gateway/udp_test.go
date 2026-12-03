package gateway

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/testclient"
)

// udpRoom is a room that tests read directly.
const udpRoom = 2

var udpRoomTarget = protocol.Target{Type: protocol.TargetRoom, ID: udpRoom}

// subscribeRoom subscribes to room id on the env's bus.
func (e *env) subscribeRoom(t *testing.T, id uint64) bus.Subscription {
	t.Helper()
	sub, err := e.bus.Subscribe(bus.Room(id), 16)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	return sub
}

// bind binds c to the env's UDP socket and has the server learn its
// address.
func (e *env) bind(t *testing.T, c *testclient.Client) *testclient.UDP {
	t.Helper()
	u, err := c.BindUDP(testContext(t), e.udpHost)
	if err != nil {
		t.Fatalf("bind: %v", err)
	}
	t.Cleanup(func() { _ = u.Close() })
	if err := u.Ping(testContext(t)); err != nil {
		t.Fatalf("udp ping: %v", err)
	}
	return u
}

// expectEnvelope waits for the next envelope at sub.
func expectEnvelope(t *testing.T, sub bus.Subscription) bus.Envelope {
	t.Helper()
	select {
	case e := <-sub.C():
		return e
	case <-time.After(5 * time.Second):
		t.Fatal("no envelope arrived")
	}
	return bus.Envelope{}
}

// expectNoEnvelope checks that nothing reaches sub for a while.
func expectNoEnvelope(t *testing.T, sub bus.Subscription) {
	t.Helper()
	select {
	case e := <-sub.C():
		t.Fatalf("unexpected envelope %+v", e.Message)
	case <-time.After(200 * time.Millisecond):
	}
}

func receive(t *testing.T, u *testclient.UDP) protocol.Message {
	t.Helper()
	m, err := u.Receive(testContext(t))
	if err != nil {
		t.Fatalf("udp receive: %v", err)
	}
	return m
}

// TestUDPExchange binds a session over each transport, sends one-way
// messages to a room in datagrams and gets the room's unreliable messages
// back in datagrams, outside the session's numbering. A message too large
// for a datagram, and any message to a session without a binding, goes
// over the connection instead.
func TestUDPExchange(t *testing.T) {
	for _, name := range []string{"tcp", "websocket"} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t, nil)
			room := e.subscribeRoom(t, udpRoom)
			c := connect(t, e.dialers()[name])
			u := e.bind(t, c)
			sentOnStream := c.LastSent()

			if err := u.Send(udpRoomTarget, "move", map[string]any{"x": 1.0}); err != nil {
				t.Fatal(err)
			}
			env := expectEnvelope(t, room)
			if !env.Unreliable || env.From != bus.Session(c.Session()) || env.Message.Name != "move" ||
				env.Message.Kind != protocol.KindMessage {
				t.Fatalf("room got %+v", env)
			}
			if c.LastSent() != sentOnStream {
				t.Fatal("a datagram used a session message ID")
			}

			if err := e.router.ToClientUnreliable(bus.Room(udpRoom), c.Session(),
				protocol.Message{Kind: protocol.KindMessage, Name: "state", Body: uint64(5)}); err != nil {
				t.Fatal(err)
			}
			m := receive(t, u)
			if m.Name != "state" || m.Body != uint64(5) || m.Target != udpRoomTarget {
				t.Fatalf("datagram %+v", m)
			}

			// Too large for a datagram: it comes over the connection.
			big := make([]byte, protocol.MaxDatagram)
			if err := e.router.ToClientUnreliable(bus.Room(udpRoom), c.Session(),
				protocol.Message{Kind: protocol.KindMessage, Name: "big", Body: big}); err != nil {
				t.Fatal(err)
			}
			sm, err := c.NextSession(testContext(t))
			if err != nil || sm.Name != "big" {
				t.Fatalf("stream got %q, %v", sm.Name, err)
			}

			// A session without a binding gets unreliable messages over its
			// connection.
			plain := connect(t, e.dialers()[name])
			if err := e.router.ToClientUnreliable(bus.Room(udpRoom), plain.Session(),
				protocol.Message{Kind: protocol.KindMessage, Name: "state"}); err != nil {
				t.Fatal(err)
			}
			if sm, err := plain.NextSession(testContext(t)); err != nil || sm.Name != "state" {
				t.Fatalf("unbound stream got %+v, %v", sm, err)
			}

			// A datagram to a room that does not exist gets not_found on
			// the connection, as a one-way message there would.
			if err := u.Send(protocol.Target{Type: protocol.TargetRoom, ID: 99}, "move", nil); err != nil {
				t.Fatal(err)
			}
			sm, err = c.NextSession(testContext(t))
			if err != nil || sm.Kind != protocol.KindError || sm.ReplyTo != 0 {
				t.Fatalf("stream got %+v, %v", sm, err)
			}
			if eb, _ := protocol.ParseError(sm); eb.Code != protocol.CodeNotFound {
				t.Fatalf("error %+v", eb)
			}
		})
	}
}

// TestUDPRejectsForgedAndReplayed sends datagrams with the wrong key, a
// replayed one, and a replayed one from another address: the room gets
// none of them and the client's address stays. A fresh datagram from a
// new address, as after a NAT rebinding, moves it.
func TestUDPRejectsForgedAndReplayed(t *testing.T) {
	e := newEnv(t, nil)
	room := e.subscribeRoom(t, udpRoom)
	c := connect(t, testclient.TCP(e.tcp))
	u := e.bind(t, c)
	b := u.Binding()

	seal := func(id uint64, key *protocol.DatagramKey) []byte {
		d, err := protocol.SealDatagram(protocol.DatagramToServer, b.ID,
			key, protocol.Message{Kind: protocol.KindMessage, ID: id, Target: udpRoomTarget, Name: "move"})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	var wrong protocol.DatagramKey
	if err := u.SendRaw(seal(100, &wrong)); err != nil {
		t.Fatal(err)
	}
	expectNoEnvelope(t, room)

	good := seal(100, &b.Key)
	for range 2 {
		if err := u.SendRaw(good); err != nil {
			t.Fatal(err)
		}
	}
	expectEnvelope(t, room)
	expectNoEnvelope(t, room)

	// The same datagram from another socket is a replay: dropped, and the
	// server keeps sending to the client's own address.
	other, err := net.DialUDP("udp", nil, e.srv.udp.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	if _, err := other.Write(good); err != nil {
		t.Fatal(err)
	}
	expectNoEnvelope(t, room)
	push := func(name string) {
		t.Helper()
		if err := e.router.ToClientUnreliable(bus.Room(udpRoom), c.Session(),
			protocol.Message{Kind: protocol.KindMessage, Name: name}); err != nil {
			t.Fatal(err)
		}
	}
	push("still-here")
	if m := receive(t, u); m.Name != "still-here" {
		t.Fatalf("got %q", m.Name)
	}

	// A fresh datagram from the other socket moves the address there.
	if _, err := other.Write(seal(101, &b.Key)); err != nil {
		t.Fatal(err)
	}
	expectEnvelope(t, room)
	push("moved")
	buf := make([]byte, protocol.MaxDatagram)
	_ = other.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, err := other.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	if m, err := protocol.OpenDatagram(buf[:n], protocol.DatagramToClient, &b.Key); err != nil || m.Name != "moved" {
		t.Fatalf("moved address got %+v, %v", m, err)
	}
}

// TestUDPBindingLifetime checks that a new binding replaces the old one,
// that a binding ends with its session, and that a server without a UDP
// socket refuses to bind.
func TestUDPBindingLifetime(t *testing.T) {
	e := newEnv(t, nil)
	room := e.subscribeRoom(t, udpRoom)
	c := connect(t, testclient.TCP(e.tcp))
	first := e.bind(t, c)
	second := e.bind(t, c)
	if first.Binding().ID == second.Binding().ID {
		t.Fatal("rebinding kept the binding ID")
	}
	if err := first.Send(udpRoomTarget, "old", nil); err != nil {
		t.Fatal(err)
	}
	expectNoEnvelope(t, room)
	if err := second.Send(udpRoomTarget, "new", nil); err != nil {
		t.Fatal(err)
	}
	if env := expectEnvelope(t, room); env.Message.Name != "new" {
		t.Fatalf("room got %q", env.Message.Name)
	}

	if err := c.Bye(testContext(t)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the binding to end with its session", func() bool {
		e.srv.mu.Lock()
		defer e.srv.mu.Unlock()
		return len(e.srv.bindings) == 0
	})
	if err := second.Send(udpRoomTarget, "late", nil); err != nil {
		t.Fatal(err)
	}
	expectNoEnvelope(t, room)

	off := newEnvUDP(t, nil, false)
	plain := connect(t, testclient.TCP(off.tcp))
	_, err := plain.BindUDP(testContext(t), "127.0.0.1")
	var se *testclient.ServerError
	if !errors.As(err, &se) || se.Code != protocol.CodeNotFound {
		t.Fatalf("bind without UDP: %v", err)
	}
}
