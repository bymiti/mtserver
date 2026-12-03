//go:build !wasip1

package sdk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
)

// newSocketStore returns the store of game, reached over the store API
// socket; an empty socket means a game with no store.
func newSocketStore(game, socket string) *Store {
	if socket == "" {
		return &Store{game: game}
	}
	return &Store{game: game, caller: &socketStore{socket: socket}}
}

// socketStore talks to the server's store API socket, connecting on first
// use and again after a connection fails.
type socketStore struct {
	socket string

	mu     sync.Mutex
	conn   *msgConn
	closed bool
}

// call implements storeCaller.
func (s *socketStore) call(ctx context.Context, name string, body any) (any, error) {
	conn, err := s.connect(ctx)
	if err != nil {
		return nil, err
	}
	out, err := conn.call(ctx, protocol.Target{}, name, body)
	var e *Error
	if err != nil && !errors.As(err, &e) {
		// A call that ended with its context, or was never sent, leaves the
		// connection as it was: answers are matched by ID, so a late one is
		// dropped. A failed write or read has closed the connection, and a
		// closed one is dropped so the next call reconnects.
		if !errors.Is(err, ErrUnsendable) && (ctx.Err() == nil || !errors.Is(err, ctx.Err())) {
			s.drop(conn)
		}
		return nil, fmt.Errorf("sdk: store %s: %w", name, err)
	}
	return out, err
}

func (s *socketStore) connect(ctx context.Context) (*msgConn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errClosed
	}
	if s.conn != nil {
		return s.conn, nil
	}
	var d net.Dialer
	dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c, err := d.DialContext(dctx, "unix", s.socket)
	if err != nil {
		return nil, fmt.Errorf("sdk: store: %w", err)
	}
	mc := newMsgConn(c)
	go func() {
		// The store API only answers, so anything else read here, or a
		// read error, ends the connection.
		_, _ = mc.read()
		s.drop(mc)
	}()
	s.conn = mc
	return mc, nil
}

func (s *socketStore) drop(mc *msgConn) {
	s.mu.Lock()
	if s.conn == mc {
		s.conn = nil
	}
	s.mu.Unlock()
	mc.close()
}

// close implements storeCaller.
func (s *socketStore) close() {
	s.mu.Lock()
	s.closed = true
	mc := s.conn
	s.conn = nil
	s.mu.Unlock()
	if mc != nil {
		mc.close()
	}
}
