package sdk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// writeTimeout bounds each write to the core.
const writeTimeout = 10 * time.Second

// errClosed reports a call whose connection closed before the answer.
var errClosed = errors.New("sdk: connection closed")

// ErrUnsendable reports a message that cannot be sent: it does not encode,
// or its encoding is larger than the connection's frame limit. Nothing was
// sent, and the connection stays up.
var ErrUnsendable = errors.New("sdk: message cannot be sent")

// msgConn sends and receives protocol messages over a Unix socket
// connection, numbering what it sends from 1. One goroutine reads; any
// number may write.
type msgConn struct {
	c  net.Conn
	fr *wire.FrameReader

	wmu    sync.Mutex
	fw     *wire.FrameWriter
	lastID uint64

	pmu     sync.Mutex
	pending map[uint64]chan protocol.Message
	closed  bool
}

func newMsgConn(c net.Conn) *msgConn {
	return &msgConn{
		c:       c,
		fr:      wire.NewFrameReader(c, 0),
		fw:      wire.NewFrameWriter(c, 0),
		pending: make(map[uint64]chan protocol.Message),
	}
}

// send numbers and writes m. When m is a request, the returned channel
// receives its answer, and is closed if the connection closes first. A
// message that cannot be sent fails with ErrUnsendable and uses no ID;
// only a failed write closes the connection.
func (mc *msgConn) send(m protocol.Message) (uint64, <-chan protocol.Message, error) {
	mc.wmu.Lock()
	defer mc.wmu.Unlock()
	m.ID = mc.lastID + 1
	payload, err := m.Marshal()
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %w", ErrUnsendable, err)
	}
	if len(payload) > wire.DefaultMaxFrame {
		return 0, nil, fmt.Errorf("%w: %d bytes, over the %d the connection carries",
			ErrUnsendable, len(payload), wire.DefaultMaxFrame)
	}
	mc.lastID = m.ID
	var ch chan protocol.Message
	if m.Kind == protocol.KindRequest {
		ch = make(chan protocol.Message, 1)
		mc.pmu.Lock()
		if mc.closed {
			mc.pmu.Unlock()
			return 0, nil, errClosed
		}
		mc.pending[m.ID] = ch
		mc.pmu.Unlock()
	}
	_ = mc.c.SetWriteDeadline(time.Now().Add(writeTimeout))
	if err := mc.fw.WriteFrame(payload); err != nil {
		mc.close()
		return 0, nil, err
	}
	return m.ID, ch, nil
}

// call sends a request and waits for its answer. An error answer is
// returned as an *Error.
func (mc *msgConn) call(ctx context.Context, target protocol.Target, name string, body any) (any, error) {
	id, ch, err := mc.send(protocol.Message{Kind: protocol.KindRequest, Target: target, Name: name, Body: body})
	if err != nil {
		return nil, err
	}
	var m protocol.Message
	var ok bool
	select {
	case m, ok = <-ch:
	case <-ctx.Done():
		// A late answer finds no caller and is dropped; the connection
		// carries on for every other call.
		mc.pmu.Lock()
		delete(mc.pending, id)
		mc.pmu.Unlock()
		return nil, ctx.Err()
	}
	if !ok {
		return nil, errClosed
	}
	if m.Kind == protocol.KindError {
		eb, err := protocol.ParseError(m)
		if err != nil {
			return nil, err
		}
		return nil, &Error{Code: string(eb.Code), Message: eb.Text}
	}
	return m.Body, nil
}

// read returns the next request or message, handing answers to the calls
// waiting for them.
func (mc *msgConn) read() (protocol.Message, error) {
	for {
		payload, err := mc.fr.ReadFrame()
		if err != nil {
			return protocol.Message{}, err
		}
		m, err := protocol.Unmarshal(payload)
		if err != nil {
			return protocol.Message{}, err
		}
		if m.Kind != protocol.KindReply && m.Kind != protocol.KindError {
			return m, nil
		}
		mc.pmu.Lock()
		ch, ok := mc.pending[m.ReplyTo]
		delete(mc.pending, m.ReplyTo)
		mc.pmu.Unlock()
		if ok {
			ch <- m
		}
	}
}

// close closes the connection and fails the calls still waiting.
func (mc *msgConn) close() {
	_ = mc.c.Close()
	mc.pmu.Lock()
	defer mc.pmu.Unlock()
	if mc.closed {
		return
	}
	mc.closed = true
	for id, ch := range mc.pending {
		close(ch)
		delete(mc.pending, id)
	}
}
