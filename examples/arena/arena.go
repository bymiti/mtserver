// Package arena is a real-time example game for gopherserver, built with
// the Go SDK. Players move on a flat, square arena; the server ticks each
// room at a fixed rate and the room moves everyone once per tick.
//
// Clients steer with the one-way message "move" {x, y}: the direction to
// move in, each component a number from -1 to 1; {0, 0} stops. Send it
// in a datagram when the client has bound one. Moves arrive batched in the
// next tick, and the last one a player sent in a tick wins.
//
// Joining answers {n, size, speed, tick_ms}: the player's number in the
// room, the arena's side length, the distance a player covers per second,
// and the tick interval. The room tells its players, over their
// connections:
//
//   - "joined" {player, n} when a player joins;
//   - "left" {player, n} when a player leaves.
//
// After every tick it broadcasts, unreliably, "state" {tick, players}:
// players is an array of [n, x, y] with x and y as 32-bit floats, a form
// that keeps a room of 80 players within one datagram.
//
// The request "stats" answers the room's tick statistics since the room
// started or the last reset: {ticks, tick_ms, elapsed_ms, late,
// handle_us, interval_ms}. handle_us has the time the room took to
// handle each tick, moves, state and broadcast included, as {mean, p50,
// p99, max} in microseconds; interval_ms has the time between the starts
// of consecutive ticks, as {p50, p99, max} in milliseconds; late counts
// intervals more than half a tick longer than tick_ms. The body
// {reset: true} starts the statistics over after answering.
package arena

import (
	"math"
	"slices"
	"time"

	sdk "github.com/goforgames/gopherserver/sdk/go"
)

// Defaults for the game's settings.
const (
	DefaultTick  = 50 * time.Millisecond // 20 ticks a second
	DefaultSize  = 1000.0                // side length of the arena
	DefaultSpeed = 200.0                 // distance per second
)

// Game is the arena game.
type Game struct {
	// Name is the game's name; empty means "arena".
	Name string
	// Tick is the time between ticks; zero means DefaultTick.
	Tick time.Duration
}

func (g *Game) tick() time.Duration {
	if g.Tick > 0 {
		return g.Tick
	}
	return DefaultTick
}

// Info implements sdk.Game.
func (g *Game) Info() sdk.Info {
	name := g.Name
	if name == "" {
		name = "arena"
	}
	return sdk.Info{Name: name, Version: "1.0.0", StateVersion: 1, Tick: g.tick()}
}

// NewRoom implements sdk.Game. A room takes no options.
func (g *Game) NewRoom(r *sdk.Room, _ any) (sdk.RoomHandler, error) {
	return &room{r: r, tick: g.tick(), players: make(map[string]*avatar)}, nil
}

// avatar is one player on the arena.
type avatar struct {
	n      uint64
	x, y   float64
	dx, dy float64 // direction, of length at most 1
}

type room struct {
	r       *sdk.Room
	tick    time.Duration
	players map[string]*avatar
	lastN   uint64
	stats   tickStats
}

// Join implements sdk.RoomHandler. A player starts at a spot on a circle
// around the centre, picked by its number, so players start apart.
func (a *room) Join(player string) (any, error) {
	n := a.add(player)
	_ = a.r.Broadcast("joined", map[string]any{"player": player, "n": n}, player)
	return map[string]any{
		"n": n, "size": DefaultSize, "speed": DefaultSpeed,
		"tick_ms": float64(a.tick) / float64(time.Millisecond),
	}, nil
}

// add places a new player and returns its number.
func (a *room) add(player string) uint64 {
	a.lastN++
	n := a.lastN
	angle := float64(n) * 2.399963 // the golden angle spreads the spots evenly
	radius := DefaultSize / 3
	a.players[player] = &avatar{
		n: n,
		x: DefaultSize/2 + radius*math.Cos(angle),
		y: DefaultSize/2 + radius*math.Sin(angle),
	}
	return n
}

// Leave implements sdk.RoomHandler.
func (a *room) Leave(player string) {
	p, ok := a.players[player]
	if !ok {
		return
	}
	delete(a.players, player)
	_ = a.r.Broadcast("left", map[string]any{"player": player, "n": p.n})
}

// Message implements sdk.RoomHandler. One-way moves arrive in ticks; a
// move sent as a request takes effect at the next tick too.
func (a *room) Message(player, name string, body any) (any, error) {
	switch name {
	case "move":
		return nil, a.steer(player, body)
	case "stats":
		answer := a.stats.report(a.tick)
		if args, _ := body.(map[string]any); args["reset"] == true {
			a.stats = tickStats{}
		}
		return answer, nil
	}
	return nil, sdk.Errorf(sdk.CodeNotFound, "unknown request %q", name)
}

// Tick implements sdk.TickHandler.
func (a *room) Tick(n uint64, messages []sdk.PlayerMessage) {
	start := time.Now()
	for _, m := range messages {
		if m.Name == "move" {
			_ = a.steer(m.Player, m.Body)
		}
	}
	_ = a.r.BroadcastUnreliable("state", map[string]any{"tick": n, "players": a.step()})
	a.stats.record(start, time.Since(start))
}

// step moves every player by one tick and returns the players' state.
func (a *room) step() []any {
	dt := a.tick.Seconds()
	state := make([]any, 0, len(a.players))
	for _, p := range a.sorted() {
		p.x = clamp(p.x+p.dx*DefaultSpeed*dt, 0, DefaultSize)
		p.y = clamp(p.y+p.dy*DefaultSpeed*dt, 0, DefaultSize)
		state = append(state, []any{p.n, float32(p.x), float32(p.y)})
	}
	return state
}

// Closing implements sdk.RoomHandler.
func (a *room) Closing(string) {}

// sorted returns the players by number.
func (a *room) sorted() []*avatar {
	ps := make([]*avatar, 0, len(a.players))
	for _, p := range a.players {
		ps = append(ps, p)
	}
	slices.SortFunc(ps, func(p, q *avatar) int { return int(p.n) - int(q.n) })
	return ps
}

// steer sets a player's direction from a move body.
func (a *room) steer(player string, body any) error {
	p, ok := a.players[player]
	if !ok {
		return sdk.Errorf(sdk.CodeForbidden, "not in the arena")
	}
	args, _ := body.(map[string]any)
	x, okX := number(args["x"])
	y, okY := number(args["y"])
	if !okX || !okY {
		return sdk.Errorf(sdk.CodeBadRequest, "move needs numbers x and y")
	}
	x, y = clamp(x, -1, 1), clamp(y, -1, 1)
	if l := math.Hypot(x, y); l > 1 {
		x, y = x/l, y/l
	}
	p.dx, p.dy = x, y
	return nil
}

// number reads any numeric wire value as a float64; NaN is refused.
func number(v any) (float64, bool) {
	var f float64
	switch n := v.(type) {
	case float64:
		f = n
	case float32:
		f = float64(n)
	case int64:
		f = float64(n)
	case uint64:
		f = float64(n)
	default:
		return 0, false
	}
	return f, !math.IsNaN(f)
}

func clamp(v, lo, hi float64) float64 { return max(lo, min(hi, v)) }
