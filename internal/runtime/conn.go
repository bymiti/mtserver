package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/transport"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// gameMaxFrame is the largest frame payload either side of a game
// connection accepts: the protocol's default limit, as no handshake
// settles another.
const gameMaxFrame = wire.DefaultMaxFrame

// errConnLost reports a call whose game connection closed before the
// answer came.
var errConnLost = errors.New("runtime: game connection lost")

// errUnsendable reports a message that cannot go to the game: it does not
// encode, or its encoding is over gameMaxFrame. Nothing was sent, and the
// connection stays up.
var errUnsendable = errors.New("runtime: message cannot be sent to the game")

// unsendableText tells a client that what it sent cannot reach the game.
const unsendableText = "the message is too large or too deeply nested for the game"

// gameConn is the core's side of one game socket connection. Both sides
// send requests, replies, messages and errors, each numbering what it
// sends from 1.
type gameConn struct {
	t            transport.Conn
	writeTimeout time.Duration

	wmu    sync.Mutex // orders writes and the IDs they carry
	lastID uint64

	pmu     sync.Mutex
	pending map[uint64]chan protocol.Message
	lost    bool

	done chan struct{} // closed once the connection is lost
	once sync.Once

	// readErr is why the reader stopped, set by its goroutine before it
	// signals that it has returned.
	readErr error
}

func newGameConn(t transport.Conn, writeTimeout time.Duration) *gameConn {
	return &gameConn{
		t:            t,
		writeTimeout: writeTimeout,
		pending:      make(map[uint64]chan protocol.Message),
		done:         make(chan struct{}),
	}
}

// write numbers m and sends it. register, when set, runs with the ID
// before the write, so an answer cannot arrive before it is expected. A
// message that cannot be sent fails with errUnsendable, uses no ID and
// leaves the connection up; only a failed write drops it.
func (c *gameConn) write(m protocol.Message, register func(id uint64)) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	m.ID = c.lastID + 1
	payload, err := m.Marshal()
	if err != nil {
		return fmt.Errorf("%w: %w", errUnsendable, err)
	}
	if len(payload) > gameMaxFrame {
		return fmt.Errorf("%w: %d bytes, over the %d the connection carries", errUnsendable, len(payload), gameMaxFrame)
	}
	c.lastID = m.ID
	if register != nil {
		register(m.ID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), c.writeTimeout)
	defer cancel()
	if err := c.t.Write(ctx, payload); err != nil {
		c.close()
		return fmt.Errorf("%w: %w", errConnLost, err)
	}
	return nil
}

// call sends request name about target and waits for its answer. An error
// answer comes back as a protocol.ErrorBody.
func (c *gameConn) call(ctx context.Context, target protocol.Target, name string, body any) (any, error) {
	ch := make(chan protocol.Message, 1)
	var id uint64
	err := c.write(protocol.Message{Kind: protocol.KindRequest, Target: target, Name: name, Body: body},
		func(reqID uint64) {
			id = reqID
			c.pmu.Lock()
			if !c.lost {
				c.pending[reqID] = ch
			}
			c.pmu.Unlock()
		})
	if err != nil {
		c.forget(id)
		return nil, err
	}
	select {
	case m, ok := <-ch:
		if !ok {
			return nil, errConnLost
		}
		if m.Kind == protocol.KindError {
			e, err := protocol.ParseError(m)
			if err != nil {
				return nil, fmt.Errorf("runtime: bad error from game: %w", err)
			}
			return nil, e
		}
		return m.Body, nil
	case <-c.done:
		return nil, errConnLost
	case <-ctx.Done():
		c.forget(id)
		return nil, ctx.Err()
	}
}

func (c *gameConn) forget(id uint64) {
	c.pmu.Lock()
	delete(c.pending, id)
	c.pmu.Unlock()
}

// notify sends one-way message name about target.
func (c *gameConn) notify(target protocol.Target, name string, body any) error {
	return c.write(protocol.Message{Kind: protocol.KindMessage, Target: target, Name: name, Body: body}, nil)
}

// reply answers request req with body.
func (c *gameConn) reply(req protocol.Message, body any) error {
	return c.write(protocol.Message{Kind: protocol.KindReply, ReplyTo: req.ID, Target: req.Target, Body: body}, nil)
}

// replyError answers request req with an error.
func (c *gameConn) replyError(req protocol.Message, e protocol.ErrorBody) error {
	return c.write(protocol.Message{Kind: protocol.KindError, ReplyTo: req.ID, Target: req.Target, Body: e.Body()}, nil)
}

// readLoop reads messages until the connection is lost. Answers go to the
// calls waiting for them; requests and messages go to handle, on this
// goroutine. It returns the error that ended the connection.
func (c *gameConn) readLoop(handle func(protocol.Message)) error {
	defer c.close()
	for {
		payload, err := c.t.Read(context.Background())
		if err != nil {
			return err
		}
		m, err := protocol.Unmarshal(payload)
		if err != nil {
			return fmt.Errorf("runtime: bad message from game: %w", err)
		}
		switch m.Kind {
		case protocol.KindReply, protocol.KindError:
			if m.ReplyTo == 0 {
				return fmt.Errorf("runtime: game sent an error that answers nothing: %v", m.Body)
			}
			c.pmu.Lock()
			ch, ok := c.pending[m.ReplyTo]
			delete(c.pending, m.ReplyTo)
			c.pmu.Unlock()
			if ok {
				ch <- m
			}
		case protocol.KindRequest, protocol.KindMessage:
			handle(m)
		default:
			return fmt.Errorf("runtime: game sent a %s message", m.Kind)
		}
	}
}

// close drops the connection and fails every call still waiting.
func (c *gameConn) close() {
	c.once.Do(func() {
		_ = c.t.Close()
		c.pmu.Lock()
		c.lost = true
		for id, ch := range c.pending {
			close(ch)
			delete(c.pending, id)
		}
		c.pmu.Unlock()
		close(c.done)
	})
}
