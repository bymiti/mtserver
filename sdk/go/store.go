package sdk

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
)

// ErrNotFound reports a key with no value.
var ErrNotFound = errors.New("sdk: not found")

// ErrNoStore reports a store call in a game that has no store socket.
var ErrNoStore = errors.New("sdk: no store socket; set " + contract.EnvStoreSocket)

// Store is the game's store: values in the game's own namespace and match
// results. A call returns once the server has committed it. It talks to
// the server's store API socket, connecting on first use and again after a
// connection fails.
type Store struct {
	game   string
	socket string // empty: no store

	mu     sync.Mutex
	conn   *msgConn
	closed bool
}

func newStore(game, socket string) *Store {
	return &Store{game: game, socket: socket}
}

// Get returns the value under key, or ErrNotFound.
func (s *Store) Get(ctx context.Context, key string) (any, error) {
	body, err := s.call(ctx, "store.get", map[string]any{"game": s.game, "key": key})
	if err != nil {
		return nil, err
	}
	return contract.ReadArgs(body).Any("value"), nil
}

// Put saves value under key, replacing any value there.
func (s *Store) Put(ctx context.Context, key string, value any) error {
	_, err := s.call(ctx, "store.put", map[string]any{"game": s.game, "key": key, "value": value})
	return err
}

// Delete removes key and reports whether it had a value.
func (s *Store) Delete(ctx context.Context, key string) (bool, error) {
	body, err := s.call(ctx, "store.delete", map[string]any{"game": s.game, "key": key})
	if err != nil {
		return false, err
	}
	deleted, _ := contract.ReadArgs(body).Any("deleted").(bool)
	return deleted, nil
}

// RecordMatch saves the result of a finished match in room between
// players, and returns the match's ID.
func (s *Store) RecordMatch(ctx context.Context, room uint64, players []string, result any) (uint64, error) {
	body, err := s.call(ctx, "match.put", map[string]any{
		"game": s.game, "room": room, "players": contract.StringsValue(players), "result": result,
	})
	if err != nil {
		return 0, err
	}
	a := contract.ReadArgs(body)
	id := a.Uint("id")
	return id, a.Err
}

// call makes one store call, connecting first when needed.
func (s *Store) call(ctx context.Context, name string, body any) (any, error) {
	if s.socket == "" {
		return nil, ErrNoStore
	}
	conn, err := s.connect(ctx)
	if err != nil {
		return nil, err
	}
	out, err := conn.call(ctx, protocol.Target{}, name, body)
	var e *Error
	switch {
	case errors.As(err, &e) && e.Code == CodeNotFound && name == "store.get":
		return nil, ErrNotFound
	case err != nil && !errors.As(err, &e):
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

func (s *Store) connect(ctx context.Context) (*msgConn, error) {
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

func (s *Store) drop(mc *msgConn) {
	s.mu.Lock()
	if s.conn == mc {
		s.conn = nil
	}
	s.mu.Unlock()
	mc.close()
}

// close closes the store's connection for good.
func (s *Store) close() {
	s.mu.Lock()
	s.closed = true
	mc := s.conn
	s.conn = nil
	s.mu.Unlock()
	if mc != nil {
		mc.close()
	}
}
