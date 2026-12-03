package storeapi

import (
	"context"
	"fmt"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/store"
)

// Request names of the store API.
const (
	CallPut       = "store.put"    // {game, key, value} → null
	CallGet       = "store.get"    // {game, key} → {value}
	CallDelete    = "store.delete" // {game, key} → {deleted}
	CallPutPlayer = "player.put"   // {id, name, data} → null
	CallGetPlayer = "player.get"   // {id} → {id, name, data}
	CallPutMatch  = "match.put"    // {game, room, players, result, ended_at?} → {id}
	CallGetMatch  = "match.get"    // {id} → {id, game, room, players, result, ended_at}
)

// call runs the store call name with request body b and returns the reply
// body.
func (s *Server) call(ctx context.Context, name string, b any) (any, error) {
	args, ok := b.(map[string]any)
	if !ok {
		return nil, badRequest("the request body is not a map")
	}
	a := argReader{m: args}
	switch name {
	case CallPut:
		game, key, value := a.str("game"), a.str("key"), a.any("value")
		if a.err != nil {
			return nil, a.err
		}
		return nil, s.store.Put(ctx, game, key, value)
	case CallGet:
		game, key := a.str("game"), a.str("key")
		if a.err != nil {
			return nil, a.err
		}
		v, err := s.store.Get(ctx, game, key)
		if err != nil {
			return nil, err
		}
		return map[string]any{"value": v}, nil
	case CallDelete:
		game, key := a.str("game"), a.str("key")
		if a.err != nil {
			return nil, a.err
		}
		deleted, err := s.store.Delete(ctx, game, key)
		if err != nil {
			return nil, err
		}
		return map[string]any{"deleted": deleted}, nil
	case CallPutPlayer:
		p := store.Player{ID: a.str("id"), Name: a.str("name"), Data: a.any("data")}
		if a.err != nil {
			return nil, a.err
		}
		return nil, s.store.PutPlayer(ctx, p)
	case CallGetPlayer:
		id := a.str("id")
		if a.err != nil {
			return nil, a.err
		}
		p, err := s.store.GetPlayer(ctx, id)
		if err != nil {
			return nil, err
		}
		return map[string]any{"id": p.ID, "name": p.Name, "data": p.Data}, nil
	case CallPutMatch:
		m := store.Match{Game: a.str("game"), Room: a.uint("room"), Players: a.strings("players"), Result: a.any("result")}
		if ms, ok := a.optionalInt("ended_at"); ok {
			m.EndedAt = timeFromMillis(ms)
		}
		if a.err != nil {
			return nil, a.err
		}
		id, err := s.store.RecordMatch(ctx, m)
		if err != nil {
			return nil, err
		}
		return map[string]any{"id": id}, nil
	case CallGetMatch:
		id := a.uint("id")
		if a.err != nil {
			return nil, a.err
		}
		m, err := s.store.GetMatch(ctx, id)
		if err != nil {
			return nil, err
		}
		players := make([]any, len(m.Players))
		for i, p := range m.Players {
			players[i] = p
		}
		return map[string]any{
			"id": m.ID, "game": m.Game, "room": m.Room, "players": players,
			"result": m.Result, "ended_at": m.EndedAt.UnixMilli(),
		}, nil
	}
	return nil, protocol.ErrorBody{Code: protocol.CodeNotFound, Text: fmt.Sprintf("no store call %q", name)}
}

func badRequest(text string) error {
	return protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: text}
}

// argReader reads request body keys, keeping the first problem in err.
type argReader struct {
	m   map[string]any
	err error
}

func (a *argReader) fail(key, problem string) {
	if a.err == nil {
		a.err = badRequest(fmt.Sprintf("%q %s", key, problem))
	}
}

func (a *argReader) any(key string) any { return a.m[key] }

func (a *argReader) str(key string) string {
	v, ok := a.m[key]
	if !ok {
		a.fail(key, "is missing")
		return ""
	}
	s, ok := v.(string)
	if !ok {
		a.fail(key, "is not a string")
	}
	return s
}

func (a *argReader) uint(key string) uint64 {
	v, ok := a.m[key]
	if !ok {
		a.fail(key, "is missing")
		return 0
	}
	n, ok := v.(uint64)
	if !ok {
		a.fail(key, "is not a uint")
	}
	return n
}

// optionalInt reads an int key that may be missing.
func (a *argReader) optionalInt(key string) (int64, bool) {
	v, ok := a.m[key]
	if !ok {
		return 0, false
	}
	n, ok := v.(int64)
	if !ok {
		a.fail(key, "is not an int")
	}
	return n, ok
}

// strings reads an array of strings; a missing key means none.
func (a *argReader) strings(key string) []string {
	v, ok := a.m[key]
	if !ok {
		return nil
	}
	arr, ok := v.([]any)
	if !ok {
		a.fail(key, "is not an array")
		return nil
	}
	out := make([]string, len(arr))
	for i, el := range arr {
		if out[i], ok = el.(string); !ok {
			a.fail(key, "holds a value that is not a string")
			return nil
		}
	}
	return out
}

func timeFromMillis(ms int64) time.Time { return time.UnixMilli(ms).UTC() }
