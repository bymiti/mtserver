package runtime

import (
	"context"
	"fmt"

	"github.com/goforgames/gopherserver/internal/protocol"
)

// link carries a room's events to the code of its game: the connection to
// the game process, which all its rooms share, or the room's own WASM
// instance.
type link interface {
	// call sends request name about target and waits for the answer. An
	// error answer comes back as a protocol.ErrorBody.
	call(ctx context.Context, target protocol.Target, name string, body any) (any, error)
	// notify sends one-way message name about target. A link that is lost
	// closes its rooms itself, so only errUnsendable may need handling by
	// the caller.
	notify(target protocol.Target, name string, body any) error
}

// encodeForGame encodes m, numbered already, for the game. A message that
// does not encode, or is larger than gameMaxFrame, fails with
// errUnsendable.
func encodeForGame(m protocol.Message) ([]byte, error) {
	payload, err := m.Marshal()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errUnsendable, err)
	}
	if len(payload) > gameMaxFrame {
		return nil, fmt.Errorf("%w: %d bytes, over the %d the connection carries", errUnsendable, len(payload), gameMaxFrame)
	}
	return payload, nil
}
