package runtime

import (
	"sync"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/runtime/internal/probe"
)

// liveSessions tracks which sessions are live, as the gateway does for
// Config.SessionLive.
type liveSessions struct {
	mu    sync.Mutex
	ended map[string]bool
}

func (l *liveSessions) live(id string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.ended[id]
}

// end ends session id: it stops being live, then the runtime hears of it.
func (l *liveSessions) end(rt *Runtime, id string) {
	l.mu.Lock()
	l.ended[id] = true
	l.mu.Unlock()
	rt.SessionEnded(id)
}

// TestEndedSessionsDoNotJoin ends sessions while their joins wait: while
// the game accepts the room the session created, and while the join sits
// behind a slow event of the room. Neither stays in the room, so each
// room still closes once its last real player leaves.
func TestEndedSessionsDoNotJoin(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		sessions := &liveSessions{ended: make(map[string]bool)}
		e := startRuntimeWith(t, func(c *Config) { c.SessionLive = sessions.live },
			spec(1, "probe", 0))
		ada, bob, cy := e.player(t, "ada"), e.player(t, "bob"), e.player(t, "cy")
		ada.createRoom(1, nil) // the game is up

		// The creator's session ends while the game accepts its room.
		before := len(e.reg.Rooms())
		if _, err := bob.publish(bus.Game(1), protocol.KindRequest, contract.ClientCreateRoom, "slow"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(probe.SlowCreate / 5)
		sessions.end(e.rt, "bob")
		wantError(t, bob.next(), protocol.CodeNotFound)
		eventually(t, "the abandoned room to close", func() bool { return len(e.reg.Rooms()) == before })

		// A join waits behind a slow event while its session ends.
		room := cy.createRoom(1, nil)
		roomAddr := bus.Room(room)
		if _, err := cy.publish(roomAddr, protocol.KindRequest, "sleep", map[string]any{"ms": uint64(500)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		dan := e.player(t, "dan")
		if _, err := dan.publish(roomAddr, protocol.KindRequest, contract.ClientJoinRoom, nil); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
		sessions.end(e.rt, "dan")
		wantReply(t, cy.next())
		wantError(t, dan.next(), protocol.CodeNotFound)
		if r, ok := e.reg.Get(room); !ok || r.Players != 1 {
			t.Fatalf("room %+v, %v; want one player", r, ok)
		}
		wantReply(t, cy.request(roomAddr, contract.ClientLeaveRoom, nil))
		eventually(t, "the room to close", func() bool { _, ok := e.reg.Get(room); return !ok })
	})
}
