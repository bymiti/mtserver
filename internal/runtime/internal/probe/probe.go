// Package probe is a small real game for the runtime's tests. Its rooms
// exercise every event and host call, the store and the ways a game can
// fail, on request. It runs as a game process, from the test binary, and
// as a WASM module, from testdata/probewasm.
package probe

import (
	"log/slog"
	"os"
	"runtime"
	"strings"
	"time"

	sdk "github.com/bymiti/mtserver/sdk/go"
)

// Environment the probe reads its settings from.
const (
	EnvName = "MTSERVER_TEST_GAME"         // the game's name
	EnvTick = "MTSERVER_TEST_GAME_TICK_MS" // its tick, in milliseconds
)

// SlowAnswer is how long the probe game takes to accept a room created with
// the options "slow", or a player joining with the body "slow".
const SlowAnswer = 500 * time.Millisecond

// Game is a small real game whose rooms exercise every event and host
// call on request.
type Game struct {
	Name string
	Tick time.Duration
}

// Info implements sdk.Game.
func (g *Game) Info() sdk.Info {
	return sdk.Info{Name: g.Name, Version: "0.1.0", StateVersion: 3, Tick: g.Tick}
}

// NewRoom implements sdk.Game.
func (g *Game) NewRoom(r *sdk.Room, options any) (sdk.RoomHandler, error) {
	switch options {
	case "refuse":
		return nil, sdk.Errorf(sdk.CodeForbidden, "refused")
	case "slow":
		time.Sleep(SlowAnswer)
	}
	return &room{r: r, bodies: make(map[string]any)}, nil
}

type room struct {
	r       *sdk.Room
	players []string
	bodies  map[string]any // what each player joined with
}

func (p *room) Join(player string, body any) (any, error) {
	if body == "slow" {
		time.Sleep(SlowAnswer)
	}
	if len(p.players) == 2 {
		return nil, sdk.Errorf(sdk.CodeForbidden, "the room is full")
	}
	p.players = append(p.players, player)
	p.bodies[player] = body
	_ = p.r.Send(player, "welcome", nil)
	return map[string]any{"seat": uint64(len(p.players))}, nil
}

func (p *room) Leave(player string) {
	for i, q := range p.players {
		if q == player {
			p.players = append(p.players[:i], p.players[i+1:]...)
			break
		}
	}
	_ = p.r.Broadcast("left", player)
}

func (p *room) Message(player, name string, body any) (any, error) {
	args, _ := body.(map[string]any)
	switch name {
	case "echo":
		return body, nil
	case "fail":
		return nil, sdk.Errorf(sdk.CodeBadRequest, "failed on purpose")
	case "pid":
		return uint64(os.Getpid()), nil
	case "sleep":
		ms, _ := args["ms"].(uint64)
		time.Sleep(time.Duration(ms) * time.Millisecond)
		return nil, nil
	case "timer":
		ms, _ := args["ms"].(uint64)
		id, err := p.r.SetTimer("t", time.Duration(ms)*time.Millisecond)
		return map[string]any{"timer": id}, err
	case "cancel":
		id, _ := args["timer"].(uint64)
		ok, err := p.r.CancelTimer(id)
		return ok, err
	case "send":
		to, _ := args["to"].(string)
		return nil, p.r.Send(to, "note", args["text"])
	case "joined with":
		return p.bodies[player], nil
	case "send named": // an empty message under the name in body
		title, _ := body.(string)
		return nil, p.r.Send(player, title, nil)
	case "broadcast named":
		title, _ := body.(string)
		return nil, p.r.Broadcast(title, nil)
	case "blast":
		if err := p.r.SendUnreliable(player, "blasted", "one"); err != nil {
			return nil, err
		}
		return nil, p.r.BroadcastUnreliable("blasted", "all")
	case "close":
		return nil, p.r.Close("asked")
	case "allocate": // use mb MiB of memory
		mb, _ := args["mb"].(uint64)
		b := make([]byte, mb<<20)
		for i := range b {
			b[i] = 1
		}
		runtime.KeepAlive(b)
		return nil, nil
	case "env": // the names of the variables in the game's environment
		names := []any{}
		for _, kv := range os.Environ() {
			name, _, _ := strings.Cut(kv, "=")
			names = append(names, name)
		}
		return names, nil
	case "log":
		return nil, p.r.Log(slog.LevelInfo, "hello from the room")
	case "say":
		return nil, p.r.Broadcast("said", map[string]any{"player": player, "body": body}, player)
	case "put":
		key, _ := args["key"].(string)
		return nil, p.r.Store().Put(p.r.Context(), key, args["value"])
	case "get":
		key, _ := args["key"].(string)
		return p.r.Store().Get(p.r.Context(), key)
	case "panic":
		panic("the probe panics on request")
	case "spin":
		for {
			runtime.Gosched()
		}
	case "exit":
		os.Exit(3)
	}
	return nil, sdk.Errorf(sdk.CodeNotFound, "unknown %q", name)
}

func (p *room) Tick(n uint64, messages []sdk.PlayerMessage) {
	names := make([]any, len(messages))
	for i, m := range messages {
		names[i] = m.Player + ":" + m.Name
	}
	_ = p.r.Broadcast("ticked", map[string]any{"tick": n, "messages": names})
}

func (p *room) Timer(id uint64, name string) {
	_ = p.r.Broadcast("fired", map[string]any{"timer": id, "name": name})
}

func (p *room) Closing(string) {}
