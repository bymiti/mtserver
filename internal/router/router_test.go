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
