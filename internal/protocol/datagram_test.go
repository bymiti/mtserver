package protocol

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

func testKey(b byte) *DatagramKey {
	var k DatagramKey
	for i := range k {
		k[i] = b + byte(i)
	}
	return &k
}

func TestDatagramRoundTrip(t *testing.T) {
	key := testKey(1)
	m := Message{Kind: KindMessage, ID: 7, Target: Target{Type: TargetRoom, ID: 3}, Name: "move",
		Body: map[string]any{"x": 1.5}}
	d, err := SealDatagram(DatagramToServer, 42, key, m)
	if err != nil {
		t.Fatal(err)
	}
	binding, ok := DatagramBinding(d)
	if !ok || binding != 42 {
		t.Fatalf("binding = %d, %v", binding, ok)
	}
	got, err := OpenDatagram(d, DatagramToServer, key)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != 7 || got.Name != "move" || got.Target != m.Target || got.Body.(map[string]any)["x"] != 1.5 {
		t.Fatalf("opened %+v", got)
	}
}

func TestDatagramRejects(t *testing.T) {
	key := testKey(1)
	m := Message{Kind: KindMessage, ID: 1, Name: "move"}
	d, err := SealDatagram(DatagramToServer, 42, key, m)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDatagram(d, DatagramToServer, testKey(2)); !errors.Is(err, ErrBadDatagram) {
		t.Errorf("wrong key: %v", err)
	}
	if _, err := OpenDatagram(d, DatagramToClient, key); !errors.Is(err, ErrBadDatagram) {
		t.Errorf("wrong direction: %v", err)
	}
	// A datagram sent one way and reflected back with its direction
	// byte flipped fails, since the tag covers the direction.
	flipped := bytes.Clone(d)
	flipped[0] = DatagramToClient
	if _, err := OpenDatagram(flipped, DatagramToClient, key); !errors.Is(err, ErrBadDatagram) {
		t.Errorf("reflected: %v", err)
	}
	for i := range d {
		bad := bytes.Clone(d)
		bad[i] ^= 0x40
		if _, err := OpenDatagram(bad, DatagramToServer, key); err == nil {
			t.Errorf("byte %d changed, still opened", i)
		}
	}
	if _, err := OpenDatagram(d[:10], DatagramToServer, key); !errors.Is(err, ErrBadDatagram) {
		t.Errorf("truncated: %v", err)
	}
	// Only one-way messages travel in datagrams.
	if _, err := SealDatagram(DatagramToServer, 42, key, Message{Kind: KindRequest, ID: 1, Name: "x"}); err == nil {
		t.Error("sealed a request")
	}
	big := Message{Kind: KindMessage, ID: 1, Name: "x", Body: make([]byte, MaxDatagram)}
	if _, err := SealDatagram(DatagramToServer, 42, key, big); !errors.Is(err, ErrDatagramTooLarge) {
		t.Errorf("oversize: %v", err)
	}
}

func TestReplayWindow(t *testing.T) {
	var w ReplayWindow
	steps := []struct {
		seq  uint64
		want bool
	}{
		{0, false}, {1, true}, {1, false}, {3, true}, {2, true}, {2, false},
		{100, true}, {36, false}, {37, true}, {37, false}, {99, true}, {101, true},
		{1000, true}, {936, false}, {937, true},
	}
	for i, s := range steps {
		if got := w.Accept(s.seq); got != s.want {
			t.Fatalf("step %d: Accept(%d) = %v, want %v", i, s.seq, got, s.want)
		}
	}
}

func FuzzOpenDatagram(f *testing.F) {
	key := testKey(1)
	d, _ := SealDatagram(DatagramToServer, 42, key, Message{Kind: KindMessage, ID: 1, Name: "move", Body: []any{1.0}})
	f.Add(d)
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(t *testing.T, b []byte) {
		m, err := OpenDatagram(b, DatagramToServer, key)
		if err != nil {
			return
		}
		again, err := SealDatagram(DatagramToServer, 42, key, m)
		if err != nil || !bytes.Equal(again, b) {
			t.Fatalf("opened datagram does not seal back to the same bytes: %v", err)
		}
	})
}

func TestUDPBindingRoundTrip(t *testing.T) {
	b := UDPBinding{ID: 9, Key: *testKey(3), Port: 7302}
	got, err := ParseUDPBinding(b.Body())
	if err != nil || got != b {
		t.Fatalf("ParseUDPBinding = %+v, %v", got, err)
	}
	for _, bad := range []any{nil, map[string]any{"binding": uint64(9), "key": []byte{1}, "port": uint64(1)},
		map[string]any{"binding": uint64(0), "key": b.Key[:], "port": uint64(1)},
		map[string]any{"binding": uint64(1), "key": b.Key[:], "port": uint64(70000)}} {
		if _, err := ParseUDPBinding(bad); err == nil {
			t.Errorf("accepted %v", bad)
		}
	}
}

// TestUDPChallengeIsSmall checks that a challenge stays about as small as
// the datagram that causes it, whatever its numbers, since it goes to an
// address nobody has confirmed.
func TestUDPChallengeIsSmall(t *testing.T) {
	for _, id := range []uint64{1, 1 << 32, math.MaxUint64} {
		m := Message{Kind: KindMessage, ID: id, Name: UDPChallenge, Body: make([]byte, UDPChallengeSize)}
		d, err := SealDatagram(DatagramToClient, math.MaxUint64, testKey(1), m)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%d bytes for sequence number %d", len(d), id)
		if len(d) > 64 {
			t.Errorf("a challenge numbered %d has %d bytes, want 64 at most", id, len(d))
		}
	}
}
