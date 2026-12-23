package gateway

import (
	"bytes"
	"errors"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/testclient"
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

// bind binds c to the env's UDP socket and confirms its address.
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
// none of them, the client's address stays, and the other address gets
// nothing back.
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
	e.pushState(t, c.Session(), "still-here", nil)
	if m := receive(t, u); m.Name != "still-here" {
		t.Fatalf("got %q", m.Name)
	}
	_ = other.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	if n, err := other.Read(make([]byte, protocol.MaxDatagram)); err == nil {
		t.Fatalf("a replay was answered with %d bytes", n)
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

// peer is one address that sends and reads a binding's datagrams by hand,
// so a test decides whether and how it answers a challenge. Peers of one
// binding share its sequence numbers.
type peer struct {
	t    *testing.T
	conn *net.UDPConn
	b    protocol.UDPBinding
	seq  *uint64
}

// peers binds c and opens n sockets with that binding. None of them has
// sent anything yet.
func (e *env) peers(t *testing.T, c *testclient.Client, n int) []*peer {
	t.Helper()
	u, err := c.BindUDP(testContext(t), e.udpHost)
	if err != nil {
		t.Fatal(err)
	}
	b := u.Binding()
	_ = u.Close()
	seq := new(uint64)
	var ps []*peer
	for range n {
		conn, err := net.DialUDP("udp", nil, e.srv.udp.LocalAddr().(*net.UDPAddr))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		ps = append(ps, &peer{t: t, conn: conn, b: b, seq: seq})
	}
	return ps
}

// send sends a message in a fresh datagram and returns the datagram.
func (p *peer) send(target protocol.Target, name string, body any) []byte {
	p.t.Helper()
	*p.seq++
	d, err := protocol.SealDatagram(protocol.DatagramToServer, p.b.ID, &p.b.Key,
		protocol.Message{Kind: protocol.KindMessage, ID: *p.seq, Target: target, Name: name, Body: body})
	if err != nil {
		p.t.Fatal(err)
	}
	p.write(d)
	return d
}

func (p *peer) write(d []byte) {
	p.t.Helper()
	if _, err := p.conn.Write(d); err != nil {
		p.t.Fatal(err)
	}
}

// read returns the next message to arrive within wait and the size of its
// datagram, or false when none does.
func (p *peer) read(wait time.Duration) (m protocol.Message, size int, ok bool) {
	p.t.Helper()
	_ = p.conn.SetReadDeadline(time.Now().Add(wait))
	buf := make([]byte, protocol.MaxDatagram)
	n, err := p.conn.Read(buf)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return protocol.Message{}, 0, false
	}
	if err != nil {
		p.t.Fatal(err)
	}
	m, err = protocol.OpenDatagram(buf[:n], protocol.DatagramToClient, &p.b.Key)
	if err != nil {
		p.t.Fatal(err)
	}
	return m, n, true
}

// expect waits for the next message, which must be name.
func (p *peer) expect(name string) protocol.Message {
	p.t.Helper()
	m, _, ok := p.read(5 * time.Second)
	if !ok || m.Name != name {
		p.t.Fatalf("got %q (%v), want %q", m.Name, ok, name)
	}
	return m
}

// expectNothing checks that nothing arrives for a while.
func (p *peer) expectNothing() {
	p.t.Helper()
	if m, _, ok := p.read(200 * time.Millisecond); ok {
		p.t.Fatalf("got an unexpected %q", m.Name)
	}
}

// challenged pings from an unconfirmed address until a challenge comes,
// since challenges are spaced out, and returns its value.
func (p *peer) challenged() []byte {
	p.t.Helper()
	for range 50 {
		p.send(protocol.Target{}, protocol.UDPPing, nil)
		m, size, ok := p.read(100 * time.Millisecond)
		if !ok {
			continue
		}
		value, isBytes := m.Body.([]byte)
		if m.Name != protocol.UDPChallenge || m.Target != (protocol.Target{}) || !isBytes ||
			len(value) != protocol.UDPChallengeSize {
			p.t.Fatalf("an unconfirmed address got %+v", m)
		}
		if size > 60 {
			p.t.Fatalf("a challenge of %d bytes", size)
		}
		return value
	}
	p.t.Fatal("no challenge came")
	return nil
}

// confirm answers a challenge and checks that the server took it.
func (p *peer) confirm(value []byte) {
	p.t.Helper()
	p.send(protocol.Target{}, protocol.UDPConfirm, value)
	p.pong()
}

// pong pings and waits for the pong, past any challenge still on its way.
func (p *peer) pong() {
	p.t.Helper()
	p.send(protocol.Target{}, protocol.UDPPing, *p.seq)
	want := *p.seq - 1
	for {
		m, _, ok := p.read(5 * time.Second)
		if ok && m.Name == protocol.UDPChallenge {
			continue
		}
		if !ok || m.Name != protocol.UDPPong || m.Body != want {
			p.t.Fatalf("got %+v (%v), want the pong", m, ok)
		}
		return
	}
}

// expectOnConnection pushes a state to c and checks that it comes over the
// connection.
func (e *env) expectOnConnection(t *testing.T, c *testclient.Client, name string) {
	t.Helper()
	e.pushState(t, c.Session(), name, nil)
	if m, err := c.NextSession(testContext(t)); err != nil || m.Name != name {
		t.Fatalf("connection got %+v, %v; want %q", m, err, name)
	}
}

// TestUDPChallenge follows a binding's first address. Until the client
// confirms it, the room's state goes over the connection and a ping gets a
// challenge instead of a pong, while the room already takes the client's
// messages. Afterwards state and pongs go there.
func TestUDPChallenge(t *testing.T) {
	e := newEnv(t, nil)
	room := e.subscribeRoom(t, udpRoom)
	c := connect(t, testclient.TCP(e.tcp))
	p := e.peers(t, c, 1)[0]
	e.expectOnConnection(t, c, "unbound")

	value := p.challenged()
	e.expectOnConnection(t, c, "challenged")
	p.send(udpRoomTarget, "move", nil)
	if env := expectEnvelope(t, room); env.Message.Name != "move" {
		t.Fatalf("room got %q", env.Message.Name)
	}
	e.expectOnConnection(t, c, "moved")

	p.confirm(value)
	e.pushState(t, c.Session(), "state", uint64(5))
	if m := p.expect("state"); m.Body != uint64(5) {
		t.Fatalf("state %+v", m)
	}
	expectNoEnvelope(t, room) // the pings and the confirmation stay in the gateway
}

// TestUDPSpoofedAddress sends valid datagrams from a second address that
// never confirms, as a client that forges its source address would. That
// address gets a few challenges and nothing else, and the state keeps
// going to the confirmed address.
func TestUDPSpoofedAddress(t *testing.T) {
	e := newEnv(t, nil)
	room := e.subscribeRoom(t, udpRoom)
	c := connect(t, testclient.TCP(e.tcp))
	ps := e.peers(t, c, 2)
	player, victim := ps[0], ps[1]
	player.confirm(player.challenged())
	time.Sleep(challengeInterval) // the next challenge may go out at once

	const states = 60
	start := time.Now()
	for i := range uint64(states) {
		victim.send(udpRoomTarget, "move", nil)
		expectEnvelope(t, room)
		e.pushState(t, c.Session(), "state", i)
		if m := player.expect("state"); m.Body != i {
			t.Fatalf("state %+v, want %d", m, i)
		}
		time.Sleep(20 * time.Millisecond)
	}
	most := 1 + int(time.Since(start)/challengeInterval)

	var value []byte
	got := 0
	for {
		m, size, ok := victim.read(200 * time.Millisecond)
		if !ok {
			break
		}
		if m.Name != protocol.UDPChallenge || size > 60 {
			t.Fatalf("the unconfirmed address got %q, %d bytes", m.Name, size)
		}
		if got++; got == 1 {
			value = m.Body.([]byte)
		} else if !bytes.Equal(value, m.Body.([]byte)) {
			t.Fatal("the value changed for the same address")
		}
	}
	if got < 2 || got > most {
		t.Fatalf("%d challenges, want 2 to %d", got, most)
	}
	player.pong()
}

// TestUDPBindAgainKeepsSpacing binds again and again, sending one datagram
// from an unconfirmed address for each binding. Together these bindings get
// no more challenges sent there than one binding would.
func TestUDPBindAgainKeepsSpacing(t *testing.T) {
	e := newEnv(t, nil)
	c := connect(t, testclient.TCP(e.tcp))
	start := time.Now()
	var ps []*peer
	for range 20 {
		p := e.peers(t, c, 1)[0]
		p.send(protocol.Target{}, protocol.UDPPing, nil)
		ps = append(ps, p)
		time.Sleep(10 * time.Millisecond) // the server reads it before the next bind
	}
	most := 1 + int(time.Since(start)/challengeInterval)
	got := 0
	for _, p := range ps {
		if _, _, ok := p.read(20 * time.Millisecond); ok {
			got++
		}
	}
	if got < 1 || got > most {
		t.Fatalf("%d challenges for %d bindings, want 1 to %d", got, len(ps), most)
	}

	// The last binding still gets its address confirmed.
	last := ps[len(ps)-1]
	last.confirm(last.challenged())
}

// TestUDPAddressChange moves a client to a new address, as after a NAT
// rebinding. State keeps going to the old address until the client confirms
// the new one, and then goes there alone.
func TestUDPAddressChange(t *testing.T) {
	e := newEnv(t, nil)
	c := connect(t, testclient.TCP(e.tcp))
	ps := e.peers(t, c, 2)
	before, after := ps[0], ps[1]
	before.confirm(before.challenged())

	value := after.challenged()
	e.pushState(t, c.Session(), "waiting", nil)
	before.expect("waiting")

	after.confirm(value)
	e.pushState(t, c.Session(), "moved", nil)
	after.expect("moved")
	before.expectNothing()

	// The old address is now like any other that is not confirmed.
	if bytes.Equal(before.challenged(), value) {
		t.Fatal("two addresses got the same challenge")
	}
}

// TestUDPConfirmRefused sends confirmations that must not move the
// client's address: with a wrong value, from another address, for an
// address that another has replaced since, and replayed.
func TestUDPConfirmRefused(t *testing.T) {
	e := newEnv(t, nil)
	c := connect(t, testclient.TCP(e.tcp))
	ps := e.peers(t, c, 2)
	a, b := ps[0], ps[1]
	// The server handles datagrams in turn, so the pong of another session's
	// ping shows that it has handled a confirmation.
	other := e.peers(t, connect(t, testclient.TCP(e.tcp)), 1)[0]
	other.confirm(other.challenged())
	confirm := func(p *peer, body any) []byte {
		t.Helper()
		d := p.send(protocol.Target{}, protocol.UDPConfirm, body)
		other.pong()
		return d
	}

	confirm(a, make([]byte, protocol.UDPChallengeSize)) // before any challenge
	e.expectOnConnection(t, c, "early")
	first := a.challenged()
	wrong := bytes.Clone(first)
	wrong[0] ^= 1
	for _, body := range []any{nil, "", []byte{}, wrong, first[:7], append(bytes.Clone(first), 0), "8 bytes."} {
		confirm(a, body)
	}
	confirm(b, first) // the right value from an address it was not sent to
	a.expectNothing()
	b.expectNothing()
	e.expectOnConnection(t, c, "refused")

	// Once b has taken a's place, the value sent to a is worth nothing, not
	// even after a gets a challenge again.
	second := b.challenged()
	confirm(a, first)
	confirm(b, first)
	e.expectOnConnection(t, c, "superseded")
	third := a.challenged()
	if bytes.Equal(first, second) || bytes.Equal(first, third) {
		t.Fatal("a new candidate address got an old value")
	}
	confirm(a, first)
	e.expectOnConnection(t, c, "outdated")

	taken := confirm(a, third)
	a.pong()
	b.confirm(b.challenged())

	// Neither the same datagram nor its value in a fresh one moves the
	// address back.
	a.write(taken)
	other.pong()
	e.pushState(t, c.Session(), "after a replay", nil)
	b.expect("after a replay")
	confirm(a, third)
	e.pushState(t, c.Session(), "state", nil)
	b.expect("state")
	a.expectNothing()
}

// TestUDPReceiveAnswersChallenges checks the test client: its Receive
// confirms the address by itself while another goroutine sends, and does
// not return the challenge.
func TestUDPReceiveAnswersChallenges(t *testing.T) {
	e := newEnv(t, nil)
	c := connect(t, testclient.TCP(e.tcp))
	u, err := c.BindUDP(testContext(t), e.udpHost)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = u.Close() }()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			if err := u.Send(protocol.Target{}, protocol.UDPPing, nil); err != nil {
				t.Error(err)
				return
			}
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	})
	m, err := u.Receive(testContext(t))
	close(stop)
	wg.Wait()
	if err != nil || m.Name != protocol.UDPPong {
		t.Fatalf("received %+v, %v; want a pong", m, err)
	}
}
