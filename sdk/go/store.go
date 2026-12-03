package sdk

import (
	"context"
	"errors"

	"github.com/goforgames/gopherserver/internal/contract"
)

// ErrNotFound reports a key with no value.
var ErrNotFound = errors.New("sdk: not found")

// ErrNoStore reports a store call in a game that has no store socket.
var ErrNoStore = errors.New("sdk: no store socket; set " + contract.EnvStoreSocket)

// storeCaller carries store API requests to the server: over the store
// socket in a game process, through the host in a WASM module.
type storeCaller interface {
	// call makes one store API request and returns the answer, an error
	// answer as an *Error.
	call(ctx context.Context, name string, body any) (any, error)
	close()
}

// Store is the game's store: values in the game's own namespace and match
// results. A call returns once the server has committed it.
type Store struct {
	game   string
	caller storeCaller // nil: no store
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

// call makes one store call.
func (s *Store) call(ctx context.Context, name string, body any) (any, error) {
	if s.caller == nil {
		return nil, ErrNoStore
	}
	out, err := s.caller.call(ctx, name, body)
	var e *Error
	if errors.As(err, &e) && e.Code == CodeNotFound && name == "store.get" {
		return nil, ErrNotFound
	}
	return out, err
}

// close closes the store's connection for good.
func (s *Store) close() {
	if s.caller != nil {
		s.caller.close()
	}
}
