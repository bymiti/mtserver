package contract

import (
	"strings"
	"testing"

	"github.com/bymiti/mtserver/internal/protocol"
)

func TestCheckClientName(t *testing.T) {
	for _, name := range []string{
		"state", "room", "user", "rooms.list", "admin.message", "Room.closed", "x.room.y", "nước đi",
		strings.Repeat("n", protocol.MaxNameLen),
	} {
		if err := CheckClientName(name); err != nil {
			t.Errorf("CheckClientName(%q) = %v", name, err)
		}
	}
	for _, name := range []string{
		"", strings.Repeat("n", protocol.MaxNameLen+1), "bad\xff",
		RoomPrefix, UserPrefix, ClientRoomClosed, ClientRoomMessage, ClientRoomVarsChanged,
		ClientUserVarsChanged, ClientUserMessage, "room.anything", "user.anything",
	} {
		if err := CheckClientName(name); err == nil {
			t.Errorf("CheckClientName(%q) accepted the name", name)
		}
	}
}
