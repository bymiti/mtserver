package runtime

import (
	"reflect"
	"testing"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
)

// TestPanicLosesOnlyItsRoom makes a room of a game process panic, several
// times over. Each time its players get an error and game_lost, as from a
// WASM room, and the process carries on with its other room and opens more.
func TestPanicLosesOnlyItsRoom(t *testing.T) {
	e := startRuntime(t, spawnSpec(socketDir(t), 1, "probe", 0))
	ada := e.player(t, "ada")
	steady := bus.Room(ada.createRoom(1, nil))
	pid := wantReply(t, ada.request(steady, "pid", nil))

	bob, cy := e.player(t, "bob"), e.player(t, "cy")
	for range 3 {
		id := bob.createRoom(1, nil)
		doomed := bus.Room(id)
		cy.join(doomed)
		wantError(t, cy.request(doomed, "panic", nil), protocol.CodeInternal)
		for _, p := range []*player{bob, cy} {
			if closed := p.expect(contract.ClientRoomClosed); !reflect.DeepEqual(closed.Body, map[string]any{"reason": contract.ReasonGameLost}) {
				t.Fatalf("closed %v", closed.Body)
			}
		}
		if got := wantReply(t, ada.request(steady, "pid", nil)); got != pid {
			t.Fatalf("the game now runs as process %v, want %v", got, pid)
		}
	}
}
