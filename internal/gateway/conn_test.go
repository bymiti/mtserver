package gateway

import (
	"bytes"
	"testing"

	"github.com/goforgames/gopherserver/internal/protocol"
)

// A client that pings faster than it reads must not grow the queue of
// pongs: only the newest one waits for the writer.
func TestPendingPongsCoalesce(t *testing.T) {
	c := &conn{wakeC: make(chan struct{}, 1)}
	var last []byte
	for i := range uint64(1000) {
		pong := protocol.Heartbeat{LastReceived: i}.Pong()
		payload, err := pong.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		c.queuePong(payload)
		last = payload
	}
	if !bytes.Equal(c.pong, last) {
		t.Fatal("the pending pong is not the newest one")
	}
	c.closing = true
	c.queuePong([]byte("late"))
	if !bytes.Equal(c.pong, last) {
		t.Fatal("a closing connection took another pong")
	}
}
