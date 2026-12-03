package arena

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
)

func newTestRoom(players int) *room {
	a := &room{tick: DefaultTick, players: make(map[string]*avatar)}
	for i := range players {
		a.add(fmt.Sprintf("player-%d", i))
	}
	return a
}

func TestStepMovesAndClamps(t *testing.T) {
	a := newTestRoom(2)
	p := a.players["player-0"]
	x0, y0 := p.x, p.y
	if err := a.steer("player-0", map[string]any{"x": 1.0, "y": int64(0)}); err != nil {
		t.Fatal(err)
	}
	a.step()
	if want := x0 + DefaultSpeed*DefaultTick.Seconds(); math.Abs(p.x-want) > 1e-9 || p.y != y0 {
		t.Fatalf("moved to %v,%v; want %v,%v", p.x, p.y, want, y0)
	}
	// A long diagonal input is cut to length 1, and the edge stops it.
	if err := a.steer("player-0", map[string]any{"x": float32(5), "y": uint64(5)}); err != nil {
		t.Fatal(err)
	}
	if l := math.Hypot(p.dx, p.dy); math.Abs(l-1) > 1e-9 {
		t.Fatalf("direction length %v", l)
	}
	for range 1000 {
		a.step()
	}
	if p.x != DefaultSize || p.y != DefaultSize {
		t.Fatalf("ended at %v,%v; want the corner", p.x, p.y)
	}
	state := a.step()
	if len(state) != 2 || state[0].([]any)[0] != uint64(1) || state[0].([]any)[1] != float32(DefaultSize) {
		t.Fatalf("state %v", state)
	}
}

func TestSteerRejects(t *testing.T) {
	a := newTestRoom(1)
	for _, body := range []any{nil, map[string]any{"x": 1.0}, map[string]any{"x": "1", "y": 0.0},
		map[string]any{"x": math.NaN(), "y": 0.0}} {
		if err := a.steer("player-0", body); err == nil {
			t.Errorf("steer(%v) succeeded", body)
		}
	}
	if err := a.steer("nobody", map[string]any{"x": 0.0, "y": 0.0}); err == nil {
		t.Error("a stranger steered")
	}
}

// TestStateFitsADatagram checks the claim in the package doc: the state
// of a room of 80 players, at the largest tick and datagram numbers,
// fits one datagram.
func TestStateFitsADatagram(t *testing.T) {
	a := newTestRoom(80)
	m := protocol.Message{Kind: protocol.KindMessage, ID: math.MaxUint32, Name: "state",
		Target: protocol.Target{Type: protocol.TargetRoom, ID: math.MaxUint32},
		Body:   map[string]any{"tick": uint64(math.MaxUint32), "players": a.step()}}
	var key protocol.DatagramKey
	if _, err := protocol.SealDatagram(protocol.DatagramToClient, math.MaxUint64, &key, m); err != nil {
		t.Fatal(err)
	}
}

func TestStats(t *testing.T) {
	var s tickStats
	start := time.Unix(100, 0)
	for i := range 100 {
		took := time.Duration(i+1) * time.Microsecond
		gap := DefaultTick
		if i == 50 {
			gap = 2 * DefaultTick
		}
		start = start.Add(gap)
		s.record(start, took)
	}
	r := s.report(DefaultTick)
	h := r["handle_us"].(map[string]any)
	iv := r["interval_ms"].(map[string]any)
	if r["ticks"] != uint64(100) || r["late"] != uint64(1) || h["p50"] != 50.0 || h["p99"] != 99.0 ||
		h["max"] != 100.0 || h["mean"] != 50.5 || iv["p50"] != 50.0 || iv["max"] != 100.0 {
		t.Fatalf("report %v", r)
	}
	if r["elapsed_ms"] != 99*50.0+50 {
		t.Fatalf("elapsed %v", r["elapsed_ms"])
	}
}
