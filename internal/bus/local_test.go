package bus

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/goforgames/gopherserver/internal/protocol"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

func TestAddresses(t *testing.T) {
	if got := Room(42); got != "room/42" {
		t.Errorf("Room(42) = %q", got)
	}
	if id, ok := Room(42).RoomID(); !ok || id != 42 {
		t.Errorf("RoomID = %d, %v", id, ok)
	}
	if id, ok := Game(7).GameID(); !ok || id != 7 {
		t.Errorf("GameID = %d, %v", id, ok)
	}
	if id, ok := Session("abc").SessionID(); !ok || id != "abc" {
		t.Errorf("SessionID = %q, %v", id, ok)
	}
	for _, a := range []Address{"room/0", "room/x", "game/", "session/", "player/1"} {
		if _, ok := a.RoomID(); ok {
			t.Errorf("%q parsed as a room", a)
		}
		if _, ok := a.GameID(); ok {
			t.Errorf("%q parsed as a game", a)
		}
		if _, ok := a.SessionID(); ok {
			t.Errorf("%q parsed as a session", a)
		}
	}
}

func TestPublishDeliversInOrder(t *testing.T) {
	b := NewLocal()
	sub, err := b.Subscribe(Room(1), 4)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	for i := range 3 {
		e := Envelope{From: Session("s"), To: Room(1), Message: protocol.Message{Kind: protocol.KindMessage, Name: "m", Body: uint64(i)}}
		if err := b.Publish(t.Context(), e); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	for i := range 3 {
		e := <-sub.C()
		if e.Message.Body != uint64(i) || e.From != Session("s") {
			t.Fatalf("envelope %d: %+v", i, e)
		}
	}
}

func TestPublishWithoutSubscriber(t *testing.T) {
	err := NewLocal().Publish(t.Context(), Envelope{To: Room(9)})
	if !errors.Is(err, ErrNoRoute) {
		t.Fatalf("Publish = %v, want ErrNoRoute", err)
	}
}

func TestSubscribeTwice(t *testing.T) {
	b := NewLocal()
	sub, err := b.Subscribe(Room(1), 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Subscribe(Room(1), 0); !errors.Is(err, ErrAddressInUse) {
		t.Fatalf("second Subscribe = %v, want ErrAddressInUse", err)
	}
	sub.Close()
	sub.Close() // a second close is harmless
	again, err := b.Subscribe(Room(1), 0)
	if err != nil {
		t.Fatalf("Subscribe after Close: %v", err)
	}
	again.Close()
	if _, open := <-sub.C(); open {
		t.Fatal("channel still open after Close")
	}
}

func TestCloseReleasesBlockedPublisher(t *testing.T) {
	b := NewLocal()
	sub, err := b.Subscribe(Room(1), 0)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- b.Publish(context.Background(), Envelope{To: Room(1)}) }()
	time.Sleep(20 * time.Millisecond) // let the publisher block on the full buffer
	sub.Close()
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatalf("blocked Publish = %v, want ErrClosed", err)
	}
}

func TestPublishHonoursContext(t *testing.T) {
	b := NewLocal()
	sub, err := b.Subscribe(Room(1), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	if err := b.Publish(ctx, Envelope{To: Room(1)}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Publish = %v, want deadline exceeded", err)
	}
}

// TestBlockedPublisherStallsOnlyItsAddress checks that a publisher waiting
// on one full subscriber does not hold up subscribing or publishing to
// other addresses.
func TestBlockedPublisherStallsOnlyItsAddress(t *testing.T) {
	b := NewLocal()
	full, err := b.Subscribe(Room(1), 0)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	blocked := make(chan error, 1)
	go func() { blocked <- b.Publish(ctx, Envelope{To: Room(1)}) }()
	time.Sleep(20 * time.Millisecond) // let the publisher block

	other, err := b.Subscribe(Room(2), 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Publish(t.Context(), Envelope{To: Room(2)}); err != nil {
		t.Fatalf("publish to another address: %v", err)
	}
	other.Close()

	cancel()
	if err := <-blocked; !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked Publish = %v, want canceled", err)
	}
	full.Close()
}

// TestUnreliableDropsWhenFull checks that an unreliable envelope never
// waits: it is delivered while the buffer has room and dropped with
// ErrDropped once it is full, while a reliable one waits.
func TestUnreliableDropsWhenFull(t *testing.T) {
	b := NewLocal()
	sub, err := b.Subscribe(Room(1), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	e := Envelope{From: Session("s"), To: Room(1), Unreliable: true,
		Message: protocol.Message{Kind: protocol.KindMessage, Name: "m"}}
	// Room in the buffer: delivered even with a context that has ended.
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	if err := b.Publish(ended, e); err != nil {
		t.Fatalf("publish with room: %v", err)
	}
	start := time.Now()
	if err := b.Publish(t.Context(), e); !errors.Is(err, ErrDropped) {
		t.Fatalf("publish to a full buffer: %v, want ErrDropped", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("an unreliable publish waited %v", took)
	}
	if got := <-sub.C(); !got.Unreliable {
		t.Fatal("the envelope lost its unreliable mark")
	}
}
