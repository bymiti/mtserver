package gateway

import (
	"errors"
	"fmt"

	"github.com/bymiti/mtserver/pkg/wire"
)

// stateVersion is the format of saved session state. A server refuses to
// restore a format it does not know, which ends the session. In a core
// update that comes too late, once the old core has stopped, so a change
// here must also raise handoverFormat in cmd/mtserver, which the old core
// checks before it freezes.
const stateVersion = 1

// sessionState is what a stopped session saves so that the next server can
// restore it: its message counters and the messages its client has not
// acknowledged. Held message IDs run without gaps up to lastSent.
type sessionState struct {
	lastSent uint64
	lastRecv uint64
	held     [][]byte
	// writeMax is the client's frame limit, for a session restored before
	// its client resumes.
	writeMax int
}

// marshal encodes the state with the wire value encoding.
func (st sessionState) marshal() ([]byte, error) {
	held := make([]any, len(st.held))
	for i, p := range st.held {
		held[i] = p
	}
	return wire.Marshal(map[string]any{
		"version":   uint64(stateVersion),
		"last_sent": st.lastSent,
		"last_recv": st.lastRecv,
		"held":      held,
		"write_max": uint64(st.writeMax),
	})
}

// unmarshalState decodes saved session state.
func unmarshalState(b []byte) (sessionState, error) {
	var st sessionState
	v, err := wire.Unmarshal(b)
	if err != nil {
		return st, err
	}
	m, ok := v.(map[string]any)
	if !ok {
		return st, errors.New("gateway: saved session state is not a map")
	}
	if version, _ := m["version"].(uint64); version != stateVersion {
		return st, fmt.Errorf("gateway: saved session state has format %v, want %d", m["version"], stateVersion)
	}
	sentOK, recvOK := false, false
	st.lastSent, sentOK = m["last_sent"].(uint64)
	st.lastRecv, recvOK = m["last_recv"].(uint64)
	held, heldOK := m["held"].([]any)
	if !sentOK || !recvOK || !heldOK || uint64(len(held)) > st.lastSent {
		return st, errors.New("gateway: saved session state is incomplete")
	}
	// A state saved without write_max takes the default frame limit.
	st.writeMax = wire.DefaultMaxFrame
	if wm, ok := m["write_max"].(uint64); ok && wm > 0 && wm <= wire.MaxFrameLimit {
		st.writeMax = int(wm)
	}
	st.held = make([][]byte, len(held))
	for i, h := range held {
		p, ok := h.([]byte)
		if !ok {
			return st, errors.New("gateway: saved session state holds a message that is not bytes")
		}
		st.held[i] = p
	}
	return st, nil
}
