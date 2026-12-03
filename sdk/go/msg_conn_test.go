//go:build !wasip1

package sdk

import (
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// TestUnsendableKeepsTheConnection sends what cannot go on the wire: it
// fails with ErrUnsendable, uses no message ID, and the connection carries
// the next message.
func TestUnsendableKeepsTheConnection(t *testing.T) {
	local, remote := net.Pipe()
	mc := newMsgConn(local)
	defer mc.close()
	got := make(chan protocol.Message, 1)
	readErr := make(chan error, 1)
	go func() {
		defer func() { _ = remote.Close() }()
		payload, err := wire.NewFrameReader(remote, 0).ReadFrame()
		if err != nil {
			readErr <- err
			return
		}
		m, err := protocol.Unmarshal(payload)
		if err != nil {
			readErr <- err
			return
		}
		got <- m
	}()

	target := protocol.Target{Type: protocol.TargetRoom, ID: 1}
	for name, body := range map[string]any{
		"too large": strings.Repeat("x", wire.DefaultMaxFrame),
		"too deep":  nested(wire.MaxDepth + 1),
	} {
		if _, _, err := mc.send(protocol.Message{Kind: protocol.KindMessage, Target: target, Name: "say", Body: body}); !errors.Is(err, ErrUnsendable) {
			t.Fatalf("%s: send = %v, want ErrUnsendable", name, err)
		}
	}
	if _, _, err := mc.send(protocol.Message{Kind: protocol.KindMessage, Target: target, Name: "say", Body: "hi"}); err != nil {
		t.Fatalf("send after the refusals: %v", err)
	}
	select {
	case m := <-got:
		if m.ID != 1 || m.Body != "hi" {
			t.Fatalf("the peer got ID %d body %v, want ID 1 body hi", m.ID, m.Body)
		}
	case err := <-readErr:
		t.Fatalf("the peer read: %v", err)
	}
}

// nested returns a value nested depth arrays deep.
func nested(depth int) any {
	var v any = "game"
	for range depth {
		v = []any{v}
	}
	return v
}
