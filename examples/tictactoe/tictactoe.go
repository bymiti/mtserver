// Package tictactoe is a turn-based example game for gopherserver, built
// with the Go SDK. Two players take seats X and O in a room; X moves first.
//
// Clients send the request "move" with {cell: 0..8}, cells numbered row by
// row. The room broadcasts:
//
//   - "start" {x, o, turn} once both seats are taken;
//   - "moved" {player, mark, cell, turn} after each move, turn naming who
//     moves next;
//   - "over" {winner, how, match}: how is "line", "draw", "forfeit" (the
//     other player left) or "timeout" (the player to move ran out of time);
//     winner is empty on a draw, and match is the ID of the stored result.
//
// The room then closes.
package tictactoe

import (
	"context"
	"log/slog"
	"strings"
	"time"

	sdk "github.com/goforgames/gopherserver/sdk/go"
)

// DefaultTurnTime is how long a player has for each move.
const DefaultTurnTime = time.Minute

// Game is the tic-tac-toe game.
type Game struct {
	// Name is the game's name; empty means "tictactoe".
	Name string
	// Version is the game version it declares; empty means "1.0.0".
	Version string
	// TurnTime is how long a player has for each move; zero means
	// DefaultTurnTime.
	TurnTime time.Duration
}

// Info implements sdk.Game.
func (g *Game) Info() sdk.Info {
	name := g.Name
	if name == "" {
		name = "tictactoe"
	}
	version := g.Version
	if version == "" {
		version = "1.0.0"
	}
	return sdk.Info{Name: name, Version: version, StateVersion: 1}
}

// NewRoom implements sdk.Game. A room takes no options.
func (g *Game) NewRoom(r *sdk.Room, _ any) (sdk.RoomHandler, error) {
	turnTime := g.TurnTime
	if turnTime <= 0 {
		turnTime = DefaultTurnTime
	}
	return &room{r: r, turnTime: turnTime}, nil
}

var marks = [2]string{"X", "O"}

// lines lists every row, column and diagonal.
var lines = [8][3]int{
	{0, 1, 2}, {3, 4, 5}, {6, 7, 8},
	{0, 3, 6}, {1, 4, 7}, {2, 5, 8},
	{0, 4, 8}, {2, 4, 6},
}

// board is the nine cells, row by row: -1 empty, else the seat that took it.
type board [9]int

func newBoard() board {
	var b board
	for i := range b {
		b[i] = -1
	}
	return b
}

// winner returns the seat that holds a whole line, or -1.
func (b *board) winner() int {
	for _, l := range lines {
		if s := b[l[0]]; s >= 0 && s == b[l[1]] && s == b[l[2]] {
			return s
		}
	}
	return -1
}

func (b *board) full() bool {
	for _, s := range b {
		if s < 0 {
			return false
		}
	}
	return true
}

// String shows the board as nine characters: X, O or "-".
func (b *board) String() string {
	var sb strings.Builder
	for _, s := range b {
		if s < 0 {
			sb.WriteByte('-')
		} else {
			sb.WriteString(marks[s])
		}
	}
	return sb.String()
}

// room is one match.
type room struct {
	r        *sdk.Room
	turnTime time.Duration

	seats   [2]string // the players at X and O; empty while free
	cells   board
	turn    int // the seat to move
	started bool
	over    bool
	timer   uint64 // the turn timer
}

func (m *room) seatOf(player string) int {
	for i, p := range m.seats {
		if p != "" && p == player {
			return i
		}
	}
	return -1
}

// Join implements sdk.RoomHandler.
func (m *room) Join(player string) (any, error) {
	if m.started {
		return nil, sdk.Errorf(sdk.CodeForbidden, "the match has started")
	}
	seat := -1
	for i, p := range m.seats {
		if p == "" {
			seat = i
			break
		}
	}
	if seat < 0 {
		return nil, sdk.Errorf(sdk.CodeForbidden, "the room is full")
	}
	m.seats[seat] = player
	if m.seats[0] != "" && m.seats[1] != "" {
		m.start()
	}
	return map[string]any{"mark": marks[seat]}, nil
}

func (m *room) start() {
	m.started = true
	m.cells = newBoard()
	m.turn = 0
	m.broadcast("start", map[string]any{"x": m.seats[0], "o": m.seats[1], "turn": m.seats[0]})
	m.startTurn()
}

// startTurn restarts the turn timer.
func (m *room) startTurn() {
	if m.timer != 0 {
		_, _ = m.r.CancelTimer(m.timer)
	}
	id, err := m.r.SetTimer("turn", m.turnTime)
	if err != nil {
		_ = m.r.Log(slog.LevelError, "setting the turn timer: "+err.Error())
	}
	m.timer = id
}

// Leave implements sdk.RoomHandler. A player who leaves a match under way
// forfeits it.
func (m *room) Leave(player string) {
	seat := m.seatOf(player)
	if seat < 0 {
		return
	}
	if m.started && !m.over {
		m.end(1-seat, "forfeit")
		return
	}
	if !m.started {
		m.seats[seat] = ""
	}
}

// Message implements sdk.RoomHandler.
func (m *room) Message(player, name string, body any) (any, error) {
	if name != "move" {
		return nil, sdk.Errorf(sdk.CodeNotFound, "unknown message %q", name)
	}
	seat := m.seatOf(player)
	switch {
	case !m.started:
		return nil, sdk.Errorf(sdk.CodeForbidden, "the match has not started")
	case m.over:
		return nil, sdk.Errorf(sdk.CodeForbidden, "the match is over")
	case seat != m.turn:
		return nil, sdk.Errorf(sdk.CodeForbidden, "it is not your turn")
	}
	cell, ok := cellOf(body)
	if !ok {
		return nil, sdk.Errorf(sdk.CodeBadRequest, "move needs {cell: 0..8}")
	}
	if m.cells[cell] >= 0 {
		return nil, sdk.Errorf(sdk.CodeBadRequest, "cell %d is taken", cell)
	}
	m.cells[cell] = seat
	m.turn = 1 - seat
	m.broadcast("moved", map[string]any{"player": player, "mark": marks[seat], "cell": uint64(cell), "turn": m.seats[m.turn]})
	switch {
	case m.cells.winner() >= 0:
		m.end(seat, "line")
	case m.cells.full():
		m.end(-1, "draw")
	default:
		m.startTurn()
	}
	return nil, nil
}

// cellOf reads the cell of a move body.
func cellOf(body any) (int, bool) {
	args, ok := body.(map[string]any)
	if !ok {
		return 0, false
	}
	switch c := args["cell"].(type) {
	case uint64:
		if c < 9 {
			return int(c), true
		}
	case int64:
		if c >= 0 && c < 9 {
			return int(c), true
		}
	}
	return 0, false
}

// Timer implements sdk.TimerHandler: the player to move ran out of time.
func (m *room) Timer(id uint64, name string) {
	if name == "turn" && id == m.timer && m.started && !m.over {
		m.end(1-m.turn, "timeout")
	}
}

// Closing implements sdk.RoomHandler. A match cut short by the server is
// not recorded.
func (m *room) Closing(string) {}

// end finishes the match: winner is a seat, or -1 for a draw. The result
// is stored before the players hear of it.
func (m *room) end(winner int, how string) {
	m.over = true
	if m.timer != 0 {
		_, _ = m.r.CancelTimer(m.timer)
	}
	winnerID := ""
	if winner >= 0 {
		winnerID = m.seats[winner]
	}
	result := map[string]any{"winner": winnerID, "how": how, "board": m.cells.String()}
	ctx, cancel := context.WithTimeout(m.r.Context(), 10*time.Second)
	defer cancel()
	over := map[string]any{"winner": winnerID, "how": how}
	id, err := m.r.Store().RecordMatch(ctx, m.r.ID(), m.seats[:], result)
	if err != nil {
		_ = m.r.Log(slog.LevelError, "recording the match: "+err.Error())
	} else {
		over["match"] = id
	}
	m.broadcast("over", over)
	_ = m.r.Close("over")
}

func (m *room) broadcast(name string, body any) {
	if err := m.r.Broadcast(name, body); err != nil {
		_ = m.r.Log(slog.LevelWarn, "broadcast "+name+": "+err.Error())
	}
}
