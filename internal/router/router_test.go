package router

import (
	"errors"
	"testing"

	"go.uber.org/goleak"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/protocol"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func subscribe(t *testing.T, b bus.Bus, a bus.Address) bus.Subscription {
	t.Helper()
	sub, err := b.Subscribe(a, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sub.Close)
	return sub
}

func TestFromClientReachesRoomAndReplyReachesSession(t *testing.T) {
	b := bus.NewLocal()
	r := New(b)
	room := subscribe(t, b, bus.Room(5))
	sess := subscribe(t, b, bus.Session("s1"))

	req := protocol.Message{
		Kind: protocol.KindRequest, ID: 3, Name: "join",
		Target: protocol.Target{Type: protocol.TargetRoom, ID: 5}, Body: "hi",
	}
	if err := r.FromClient(t.Context(), "s1", req); err != nil {
		t.Fatalf("FromClient: %v", err)
	}
	e := <-room.C()
	if e.From != bus.Session("s1") || e.To != bus.Room(5) || e.Message.Name != "join" {
		t.Fatalf("room got %+v", e)
	}

	if err := r.Reply(t.Context(), e, "ok"); err != nil {
		t.Fatalf("Reply: %v", err)
	}
	got := <-sess.C()
	want := protocol.Target{Type: protocol.TargetRoom, ID: 5}
	m := got.Message
	if m.Kind != protocol.KindReply || m.ReplyTo != 3 || m.Target != want || m.Body != "ok" || m.ID != 0 {
		t.Fatalf("session got %+v", m)
	}
}

func TestReplyError(t *testing.T) {
	b := bus.NewLocal()
	r := New(b)
	sess := subscribe(t, b, bus.Session("s1"))
	e := bus.Envelope{From: bus.Session("s1"), To: bus.Game(2), Message: protocol.Message{ID: 9}}
	if err := r.ReplyError(t.Context(), e, protocol.CodeBadRequest, "no"); err != nil {
		t.Fatal(err)
	}
	m := (<-sess.C()).Message
	if m.Kind != protocol.KindError || m.ReplyTo != 9 || m.Target != (protocol.Target{Type: protocol.TargetGame, ID: 2}) {
		t.Fatalf("got %+v", m)
	}
	m.ID = 1
	body, err := protocol.ParseError(m)
	if err != nil || body.Code != protocol.CodeBadRequest || body.Text != "no" {
		t.Fatalf("ParseError = %+v, %v", body, err)
	}
}

func TestNotFound(t *testing.T) {
	r := New(bus.NewLocal())
	toServer := protocol.Message{Kind: protocol.KindRequest, ID: 1, Name: "x"}
	if err := r.FromClient(t.Context(), "s", toServer); !errors.Is(err, ErrNotFound) {
		t.Errorf("server target: %v", err)
	}
	toRoom := toServer
	toRoom.Target = protocol.Target{Type: protocol.TargetRoom, ID: 1}
	if err := r.FromClient(t.Context(), "s", toRoom); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing room: %v", err)
	}
	if err := r.ToClient(t.Context(), bus.Room(1), "gone", protocol.Message{}); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing session: %v", err)
	}
	if err := r.ToClient(t.Context(), bus.Session("x"), "s", protocol.Message{}); err == nil {
		t.Error("ToClient accepted a session as the source")
	}
}

// TestServerTarget routes a message with no target to the server's address
// and one from the server to a client with no target.
func TestServerTarget(t *testing.T) {
	b := bus.NewLocal()
	r := New(b)
	srv, err := b.Subscribe(bus.Server, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	sess, err := b.Subscribe(bus.Session("s"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	m := protocol.Message{Kind: protocol.KindRequest, ID: 3, Name: "user.message"}
	if err := r.FromClient(t.Context(), "s", m); err != nil {
		t.Fatal(err)
	}
	if e := <-srv.C(); e.From != bus.Session("s") || e.To != bus.Server || e.Message.ID != 3 {
		t.Fatalf("server got %+v", e)
	}
	if err := r.ToClient(t.Context(), bus.Server, "s", protocol.Message{Kind: protocol.KindMessage, Name: "n"}); err != nil {
		t.Fatal(err)
	}
	if e := <-sess.C(); e.Message.Target != (protocol.Target{}) || e.From != bus.Server {
		t.Fatalf("client got %+v", e)
	}
}

// TestUnreliableBothWays checks that unreliable deliveries carry the mark
// and drop at once when the receiver is full.
func TestUnreliableBothWays(t *testing.T) {
	b := bus.NewLocal()
	r := New(b)
	room, err := b.Subscribe(bus.Room(5), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(room.Close)
	sess, err := b.Subscribe(bus.Session("s1"), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sess.Close)

	in := protocol.Message{Kind: protocol.KindMessage, ID: 9, Name: "move",
		Target: protocol.Target{Type: protocol.TargetRoom, ID: 5}}
	for i, want := range []error{nil, bus.ErrDropped} {
		if err := r.FromClientUnreliable("s1", in); !errors.Is(err, want) {
			t.Fatalf("from client %d: %v, want %v", i, err, want)
		}
	}
	if e := <-room.C(); !e.Unreliable || e.From != bus.Session("s1") {
		t.Fatalf("room got %+v", e)
	}
	out := protocol.Message{Kind: protocol.KindMessage, Name: "state"}
	for i, want := range []error{nil, bus.ErrDropped} {
		if err := r.ToClientUnreliable(bus.Room(5), "s1", out); !errors.Is(err, want) {
			t.Fatalf("to client %d: %v, want %v", i, err, want)
		}
	}
	if e := <-sess.C(); !e.Unreliable || e.Message.Target != (protocol.Target{Type: protocol.TargetRoom, ID: 5}) {
		t.Fatalf("session got %+v", e)
	}
	if err := r.FromClientUnreliable("s1", protocol.Message{Kind: protocol.KindMessage, ID: 1, Name: "x",
		Target: protocol.Target{Type: protocol.TargetRoom, ID: 6}}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("no such room: %v", err)
	}
}
