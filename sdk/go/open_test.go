//go:build !wasip1

package sdk

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
)

// eagerGame is a game whose rooms make every host call in NewRoom and again
// in Join, and keep the errors.
type eagerGame struct{ early, joined map[string]error }

func (g *eagerGame) Info() Info { return Info{Name: "eager", Version: "1"} }

func (g *eagerGame) NewRoom(r *Room, _ any) (RoomHandler, error) {
	g.early = hostCalls(r)
	return &eagerRoom{keepRoom: keepRoom{closed: make(chan closing, 1)}, g: g, r: r}, r.Log(slog.LevelInfo, "opening")
}

type eagerRoom struct {
	keepRoom
	g *eagerGame
	r *Room
}

func (e *eagerRoom) Join(string, any) (any, error) {
	e.g.joined = hostCalls(e.r)
	return nil, nil
}

// hostCalls makes each host call that needs an open room.
func hostCalls(r *Room) map[string]error {
	// The fake core answers no request, so the calls that wait give up.
	ctx, cancel := context.WithTimeout(r.ctx, 50*time.Millisecond)
	defer cancel()
	short := newRoom(ctx, r.id, r.host, r.store)
	short.opening.Store(r.opening.Load())
	_, setErr := short.SetTimer("t", time.Second)
	_, cancelErr := short.CancelTimer(1)
	return map[string]error{
		"Send":                r.Send("ada", "hi", nil),
		"SendUnreliable":      r.SendUnreliable("ada", "hi", nil),
		"Broadcast":           r.Broadcast("hi", nil),
		"BroadcastUnreliable": r.BroadcastUnreliable("hi", nil),
		"SetVars":             r.SetVars(map[string]any{"a": 1}),
		"Close":               r.Close("over"),
		"SetTimer":            setErr,
		"CancelTimer":         cancelErr,
	}
}

// TestHostCallsBeforeTheRoomIsOpen makes host calls in NewRoom, when the
// server does not know the room yet. They fail instead of being lost
// without a word, and work from the first Join on.
func TestHostCallsBeforeTheRoomIsOpen(t *testing.T) {
	game := &eagerGame{}
	core := dialCore(t, serveGame(t, game))
	core.must(1, contract.RoomCreated, map[string]any{"options": nil})
	for name, err := range game.early {
		if !errors.Is(err, ErrNotOpen) {
			t.Errorf("%s in NewRoom: %v, want ErrNotOpen", name, err)
		}
	}
	core.must(1, contract.PlayerJoined, map[string]any{"player": "ada", "body": nil})
	for name, err := range game.joined {
		if errors.Is(err, ErrNotOpen) {
			t.Errorf("%s in Join: %v", name, err)
		}
	}
	if m := <-core.host; m.Name != contract.Log {
		t.Errorf("the first host call that arrived is %s, want log", m.Name)
	}
}
