package runtime

import (
	"strings"
	"testing"
	"time"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// nested returns a value nested depth arrays deep.
func nested(depth int) any {
	var v any = "core"
	for range depth {
		v = []any{v}
	}
	return v
}

// TestMessagesTooLargeForTheGame sends a room what fits a client frame but
// not, once wrapped as an event, the game connection: the sender gets an
// error, and the game, its process and its other rooms carry on.
func TestMessagesTooLargeForTheGame(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		e := startRuntime(t, spec(1, "probe", 0))
		ada, bob := e.player(t, "ada"), e.player(t, "bob")
		adaRoom := bus.Room(ada.createRoom(1, nil))
		bobRoom := bus.Room(bob.createRoom(1, nil))
		pid := wantReply(t, bob.request(bobRoom, "pid", nil))

		big := strings.Repeat("x", wire.DefaultMaxFrame-16)
		wantError(t, ada.request(adaRoom, "echo", big), protocol.CodeBadRequest)
		ada.tell(adaRoom, "say", big)
		wantError(t, ada.next(), protocol.CodeBadRequest)
		wantError(t, ada.request(bus.Game(1), contract.ClientCreateRoom, big), protocol.CodeBadRequest)
		// A body at the deepest nesting a client may send is one level too
		// deep once wrapped.
		wantError(t, ada.request(adaRoom, "echo", nested(wire.MaxDepth)), protocol.CodeBadRequest)

		if got := wantReply(t, ada.request(adaRoom, "echo", "still here")); got != "still here" {
			t.Fatalf("echo answered %v", got)
		}
		if got := wantReply(t, bob.request(bobRoom, "pid", nil)); got != pid {
			t.Fatalf("the game process changed from %v to %v", pid, got)
		}
		bob.quiet(100 * time.Millisecond)
		ada.quiet(0)
	})
}

// TestTickBatchLimits fills a room's next tick: messages that would make
// the tick too large, or hold too many values, are refused with
// rate_limited, and the tick carries every message taken.
func TestTickBatchLimits(t *testing.T) {
	bothKinds(t, func(t *testing.T, spec specFunc) {
		const tick = 2 * time.Second
		e := startRuntime(t, spec(1, "ticker", tick))
		ada := e.player(t, "ada")
		room := bus.Room(ada.createRoom(1, nil))

		// Send right after a tick, so every message falls in the next one.
		sendBurst := func(n int, body any) {
			t.Helper()
			ada.expect("ticked")
			start := time.Now()
			for range n {
				ada.tell(room, "m", body)
			}
			if took := time.Since(start); took > tick/2 {
				t.Fatalf("sending took %v, too close to the tick", took)
			}
		}
		// collect reads until the next tick and returns how many messages it
		// carried and how many were refused.
		collect := func() (carried, refused int) {
			t.Helper()
			for {
				m := ada.next()
				if m.Kind == protocol.KindError {
					wantError(t, m, protocol.CodeRateLimited)
					refused++
					continue
				}
				if m.Name != "ticked" {
					t.Fatalf("got %s %q", m.Kind, m.Name)
				}
				return len(m.Body.(map[string]any)["messages"].([]any)), refused
			}
		}

		// By size: three 300 KB messages fit a tick, the fourth does not.
		sendBurst(4, strings.Repeat("x", 300<<10))
		if carried, refused := collect(); carried != 3 || refused != 1 {
			t.Fatalf("the tick carried %d and refused %d, want 3 and 1", carried, refused)
		}

		// By values: each message is four values (the entry, player, name and
		// a null body), so 16 383 fit beside the tick's own three.
		const fit = (wire.MaxValues - 3) / 4
		sendBurst(fit+5, nil)
		if carried, refused := collect(); carried != fit || refused != 5 {
			t.Fatalf("the tick carried %d and refused %d, want %d and 5", carried, refused, fit)
		}

		// The next tick takes messages again.
		sendBurst(1, "again")
		if carried, refused := collect(); carried != 1 || refused != 0 {
			t.Fatalf("the tick carried %d and refused %d, want 1 and 0", carried, refused)
		}
	})
}
