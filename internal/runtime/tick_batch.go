package runtime

import (
	"math"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// tickSlack covers what the encoding of a full tick adds beyond its parts
// as measured: the longer length of its messages array.
const tickSlack = 16

// tickBatch holds the one-way messages a ticked room's players sent since
// the last tick. It takes a message only while the tick that will carry it
// still encodes and fits the game connection, so one player cannot make a
// tick, and with it every other player's messages, undeliverable.
type tickBatch struct {
	target   protocol.Target
	messages []any
	bytes    int // encoded size of messages, as elements of the tick's array
	values   int // values in messages, counted as the encoder counts them
}

func newTickBatch(target protocol.Target) *tickBatch {
	return &tickBatch{target: target}
}

// tickMessage is the tick event carrying messages.
func tickMessage(target protocol.Target, tick uint64, messages []any) protocol.Message {
	return protocol.Message{Kind: protocol.KindMessage, Target: target, Name: contract.Tick,
		Body: map[string]any{"tick": tick, "messages": messages}}
}

// tickSize returns the encoded size of a tick holding messages, with the
// tick and message numbers as long as they can be.
func tickSize(target protocol.Target, messages []any) (int, error) {
	m := tickMessage(target, math.MaxUint64, messages)
	m.ID = math.MaxUint64
	payload, err := m.Marshal()
	return len(payload), err
}

// add takes entry into the next tick. It refuses an entry that cannot be
// in any tick with bad_request, and one that does not fit beside the
// messages already waiting with rate_limited.
func (b *tickBatch) add(entry map[string]any) *protocol.ErrorBody {
	// A tick holding only entry checks its types, depth and value count
	// where it will sit, and measures it.
	alone, err := tickSize(b.target, []any{entry})
	if err == nil && alone+tickSlack > gameMaxFrame {
		err = errUnsendable
	}
	if err != nil {
		return &protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: unsendableText}
	}
	empty, _ := tickSize(b.target, []any{})
	size := alone - empty
	n := countValues(entry)
	// The tick's own values: its map, the tick number and the array.
	const tickValues = 3
	if empty+b.bytes+size+tickSlack > gameMaxFrame || tickValues+b.values+n > wire.MaxValues {
		return &protocol.ErrorBody{Code: protocol.CodeRateLimited, Text: "too many messages for the room's next tick; retry later"}
	}
	b.messages = append(b.messages, entry)
	b.bytes += size
	b.values += n
	return nil
}

// take returns the waiting messages, never nil, and empties the batch.
func (b *tickBatch) take() []any {
	messages := b.messages
	if messages == nil {
		messages = []any{}
	}
	b.messages, b.bytes, b.values = nil, 0, 0
	return messages
}

// countValues counts v and every value nested in it, as wire's encoder
// does against wire.MaxValues.
func countValues(v any) int {
	n := 1
	switch x := v.(type) {
	case []any:
		for _, el := range x {
			n += countValues(el)
		}
	case map[string]any:
		for _, el := range x {
			n += countValues(el)
		}
	}
	return n
}
