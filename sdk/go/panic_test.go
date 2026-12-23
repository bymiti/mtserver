//go:build !wasip1

package sdk

import (
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
)

// brittleGame is a game whose code panics on an event that carries the word
// "panic". It counts the calls that rooms get after they panicked.
type brittleGame struct{ callsAfter atomic.Int64 }

func (g *brittleGame) Info() Info { return Info{Name: "brittle", Version: "1", Tick: time.Second} }

func (g *brittleGame) NewRoom(_ *Room, options any) (RoomHandler, error) {
	r := &brittleRoom{g: g}
	r.check(options)
	return r, nil
}

type brittleRoom struct {
	g        *brittleGame
	panicked bool
}

func (b *brittleRoom) check(v any) {
	if b.panicked {
		b.g.callsAfter.Add(1)
	}
	if v == "panic" {
		b.panicked = true
		_ = v.(int64) // the mistake a game makes most: trusting a type
	}
}

func (b *brittleRoom) Join(_ string, body any) (any, error) { b.check(body); return nil, nil }
func (b *brittleRoom) Leave(player string)                  { b.check(player) }
func (b *brittleRoom) Closing(reason string)                { b.check(reason) }
func (b *brittleRoom) Timer(_ uint64, name string)          { b.check(name) }
func (b *brittleRoom) Message(_, _ string, body any) (any, error) {
	b.check(body)
	return body, nil
}
func (b *brittleRoom) Tick(_ uint64, messages []PlayerMessage) {
	for _, m := range messages {
		b.check(m.Body)
	}
}

// tell sends a one-way message about room id.
func (fc *fakeCore) tell(id uint64, name string, body any) {
	fc.t.Helper()
	m := protocol.Message{Kind: protocol.KindMessage, Target: protocol.Target{Type: protocol.TargetRoom, ID: id}, Name: name, Body: body}
	if _, _, err := fc.mc.send(m); err != nil {
		fc.t.Fatal(err)
	}
}

// wantCode sends a request about room id, which must fail with code.
func (fc *fakeCore) wantCode(id uint64, name string, body any, code string) {
	fc.t.Helper()
	_, err := fc.call(id, name, body)
	if e := (*Error)(nil); !errors.As(err, &e) || e.Code != code {
		fc.t.Fatalf("%s in room %d got %v, want %s", name, id, err, code)
	}
}

// wantClose waits for the game to ask for room id to close with game_lost.
func (fc *fakeCore) wantClose(id uint64) {
	fc.t.Helper()
	select {
	case m := <-fc.host:
		want := map[string]any{"reason": contract.ReasonGameLost}
		if m.Name != contract.CloseRoom || m.Target.ID != id || !reflect.DeepEqual(m.Body, want) {
			fc.t.Fatalf("the game sent %s %v about room %d, want room.close %v about room %d",
				m.Name, m.Body, m.Target.ID, want, id)
		}
	case <-time.After(5 * time.Second):
		fc.t.Fatalf("the game did not ask for room %d to close", id)
	}
}

func said(body any) map[string]any {
	return map[string]any{"player": "ada", "name": "say", "body": body}
}

// TestPanicClosesOnlyItsRoom makes the game panic in each of its methods, a
// new room each time, in one process. A request it was handling fails with
// internal, and the room asks to be closed. Until it is, it answers without
// the game, while another room plays on.
func TestPanicClosesOnlyItsRoom(t *testing.T) {
	game := &brittleGame{}
	core := dialCore(t, serveGame(t, game))
	const steady = 1
	core.must(steady, contract.RoomCreated, map[string]any{"options": nil})
	stillPlays := func(t *testing.T) {
		t.Helper()
		if got := core.must(steady, contract.PlayerMessage, said("hi")); got != "hi" {
			t.Fatalf("the other room answered %v", got)
		}
	}

	for i, tc := range []struct {
		method  string
		event   string
		body    map[string]any
		request bool
	}{
		{"Join", contract.PlayerJoined, map[string]any{"player": "ada", "body": "panic"}, true},
		{"Message", contract.PlayerMessage, said("panic"), true},
		{"Message one-way", contract.PlayerMessage, said("panic"), false},
		{"Leave", contract.PlayerLeft, map[string]any{"player": "panic"}, false},
		{"Tick", contract.Tick, map[string]any{"tick": uint64(1), "messages": []any{said("panic")}}, false},
		{"Timer", contract.Timer, map[string]any{"timer": uint64(1), "name": "panic"}, false},
	} {
		t.Run(tc.method, func(t *testing.T) {
			id := uint64(10 + i)
			core.must(id, contract.RoomCreated, map[string]any{"options": nil})
			if tc.request {
				core.wantCode(id, tc.event, tc.body, CodeInternal)
			} else {
				core.tell(id, tc.event, tc.body)
			}
			core.wantClose(id)

			core.wantCode(id, contract.PlayerMessage, said("hi"), CodeInternal)
			core.wantCode(id, contract.PlayerJoined, map[string]any{"player": "bob"}, CodeInternal)
			core.tell(id, contract.Tick, map[string]any{"tick": uint64(2), "messages": []any{said("hi")}})
			core.tell(id, contract.PlayerLeft, map[string]any{"player": "ada"})
			if got := core.must(id, contract.RoomSync, nil); got != nil {
				t.Fatalf("room.sync answered %v", got)
			}
			if got := core.must(id, contract.RoomClosing, map[string]any{"reason": contract.ReasonGameLost}); got != nil {
				t.Fatalf("room.closing answered %v", got)
			}
			core.wantCode(id, contract.PlayerMessage, said("hi"), CodeNotFound)
			stillPlays(t)
		})
	}

	// These two leave no room to close, so the game asks for nothing.
	t.Run("NewRoom", func(t *testing.T) {
		core.wantCode(30, contract.RoomCreated, map[string]any{"options": "panic"}, CodeInternal)
		core.wantCode(30, contract.PlayerMessage, said("hi"), CodeNotFound)
		stillPlays(t)
	})
	t.Run("Closing", func(t *testing.T) {
		core.must(31, contract.RoomCreated, map[string]any{"options": nil})
		core.wantCode(31, contract.RoomClosing, map[string]any{"reason": "panic"}, CodeInternal)
		core.wantCode(31, contract.PlayerMessage, said("hi"), CodeNotFound)
		stillPlays(t)
	})
	select {
	case m := <-core.host:
		t.Errorf("the game sent %s about room %d, want nothing", m.Name, m.Target.ID)
	default:
	}
	if n := game.callsAfter.Load(); n != 0 {
		t.Errorf("the game got %d calls for rooms that had panicked, want 0", n)
	}
}

// TestPanicIsLogged checks what the author gets to find the bug with: the
// panic, its room and the line it came from.
func TestPanicIsLogged(t *testing.T) {
	var logged strings.Builder
	h := &gameHost{game: &brittleGame{}, logger: slog.New(slog.NewTextHandler(&logged, nil)), rooms: map[uint64]*roomWorker{}}
	w := &roomWorker{h: h, room: &Room{id: 7, host: h}}
	w.ev = roomEvents{game: h.game, room: w.room, reply: w.reply}
	created := protocol.Message{Kind: protocol.KindRequest, Name: contract.RoomCreated, Body: map[string]any{"options": "panic"}}
	if !w.handle(created) {
		t.Error("a room that was never made did not close")
	}
	for _, want := range []string{"room=7", "interface conversion", "brittleGame", "panic_test.go"} {
		if !strings.Contains(logged.String(), want) {
			t.Errorf("the log lacks %q:\n%s", want, logged.String())
		}
	}
}

// TestDeadRoomIsNotHandedOver updates the core while a room whose game
// panicked waits to be closed. The room syncs like any other, but the next
// core does not get it back, so that core tells the players it is lost.
func TestDeadRoomIsNotHandedOver(t *testing.T) {
	game := &brittleGame{}
	sock := serveGame(t, game)
	old := dialCore(t, sock)
	for _, id := range []uint64{1, 2} {
		old.must(id, contract.RoomCreated, map[string]any{"options": nil})
	}
	old.wantCode(2, contract.PlayerMessage, said("panic"), CodeInternal)
	old.wantClose(2)
	for _, id := range []uint64{1, 2} {
		old.must(id, contract.RoomSync, nil)
	}
	old.must(0, contract.Detach, nil)
	old.close()

	next := dialCore(t, sock)
	got := next.must(0, contract.Attach, map[string]any{"rooms": []any{uint64(1), uint64(2)}})
	if want := map[string]any{"rooms": []any{uint64(1)}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("attach answered %v, want %v", got, want)
	}
	if got := next.must(1, contract.PlayerMessage, said("hi")); got != "hi" {
		t.Fatalf("the other room answered %v", got)
	}
	next.wantCode(2, contract.PlayerMessage, said("hi"), CodeNotFound)
	if n := game.callsAfter.Load(); n != 0 {
		t.Errorf("the game got %d calls for a room that had panicked, want 0", n)
	}
}

// sulkyGame is a game whose rooms panic as they close.
type sulkyGame struct{ closing chan string }

func (g *sulkyGame) Info() Info                              { return Info{Name: "sulky", Version: "1"} }
func (g *sulkyGame) NewRoom(*Room, any) (RoomHandler, error) { return &sulkyRoom{g: g}, nil }

type sulkyRoom struct {
	awkwardRoom
	g *sulkyGame
}

func (r *sulkyRoom) Closing(reason string) {
	r.g.closing <- reason
	panic("no")
}

// TestPanicInLostRoom panics in the Closing of a room that the next core did
// not take over. That core does not know the room, so the game must not ask
// it to close the room.
func TestPanicInLostRoom(t *testing.T) {
	game := &sulkyGame{closing: make(chan string, 1)}
	sock := serveGame(t, game)
	old := dialCore(t, sock)
	old.must(1, contract.RoomCreated, map[string]any{"options": nil})
	old.must(0, contract.Detach, nil)
	old.close()

	next := dialCore(t, sock)
	next.must(0, contract.Attach, map[string]any{"rooms": []any{}})
	select {
	case reason := <-game.closing:
		if reason != contract.ReasonGameLost {
			t.Fatalf("closing for %q, want %q", reason, contract.ReasonGameLost)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the lost room did not close")
	}
	select {
	case m := <-next.host:
		t.Fatalf("the game sent %s about room %d, want nothing", m.Name, m.Target.ID)
	case <-time.After(100 * time.Millisecond):
	}
}

// awkwardGame answers with things that cannot be sent.
type awkwardGame struct{}

func (awkwardGame) Info() Info                              { return Info{Name: "awkward", Version: "1"} }
func (awkwardGame) NewRoom(*Room, any) (RoomHandler, error) { return awkwardRoom{}, nil }

type awkwardRoom struct{}

func (awkwardRoom) Join(string, any) (any, error) { return nil, nil }
func (awkwardRoom) Leave(string)                  {}
func (awkwardRoom) Closing(string)                {}
func (awkwardRoom) Message(_, name string, _ any) (any, error) {
	switch name {
	case "type":
		return []string{"a"}, nil
	case "size":
		return make([]byte, 2<<20), nil
	case "depth":
		var v any
		for range 100 {
			v = []any{v}
		}
		return v, nil
	case "error":
		return nil, Errorf(CodeForbidden, "not text: \xff")
	}
	return nil, nil
}

// TestUnsendableAnswers returns answers that cannot be sent, for different
// reasons. The client gets the same text for each, which blames no one cause,
// and the connection lives on.
func TestUnsendableAnswers(t *testing.T) {
	core := dialCore(t, serveGame(t, awkwardGame{}))
	core.must(1, contract.RoomCreated, map[string]any{"options": nil})
	for _, cause := range []string{"type", "size", "depth", "error"} {
		_, err := core.call(1, contract.PlayerMessage, map[string]any{"player": "ada", "name": cause, "body": nil})
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeInternal || e.Message != "the game's answer could not be sent; see the game's log" {
			t.Errorf("%s: got %v", cause, err)
		}
	}
	core.must(1, contract.PlayerMessage, map[string]any{"player": "ada", "name": "fine", "body": nil})
}
