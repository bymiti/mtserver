package sdk

import (
	"errors"
	"fmt"
	"log/slog"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/pkg/wire"
)

// ErrUnsendable reports a message that cannot be sent: it does not encode,
// or its encoding is larger than the connection's frame limit. Nothing was
// sent, and the connection stays up.
var ErrUnsendable = errors.New("sdk: message cannot be sent")

// describe answers the server's game.describe with game's info.
func describe(game Game) map[string]any {
	info := game.Info()
	return map[string]any{
		"version": contract.Version, "name": info.Name, "game_version": info.Version,
		"state_version": info.StateVersion, "tick_ms": uint64(max(info.Tick, 0).Milliseconds()),
	}
}

// roomEvents runs the handler of one room: it turns the server's events
// about the room into calls on the handler, one at a time, and answers the
// requests among them through reply.
type roomEvents struct {
	game    Game
	room    *Room
	handler RoomHandler // nil until the room is created
	reply   func(m protocol.Message, body any, err error)
}

// handle runs one event and reports whether the room has closed.
func (re *roomEvents) handle(m protocol.Message) (closed bool) {
	a := contract.ReadArgs(m.Body)
	if m.Name == contract.RoomCreated {
		if re.handler != nil {
			re.reply(m, nil, &Error{Code: CodeBadRequest, Message: "the room exists"})
			return false
		}
		h, err := re.game.NewRoom(re.room, a.Any("options"))
		if err == nil && h == nil {
			err = &Error{Code: CodeInternal, Message: "no room handler"}
		}
		re.reply(m, nil, err)
		re.handler = h
		return err != nil
	}
	if re.handler == nil {
		re.reply(m, nil, &Error{Code: CodeNotFound, Message: "no such room"})
		return false
	}
	re.room.opening.Store(false) // events come only to an open room
	switch m.Name {
	case contract.RoomSync:
		// The events before it are handled, in order, by now.
		re.reply(m, nil, nil)
	case contract.PlayerJoined:
		player, body := a.Str("player"), a.Any("body")
		if a.Err != nil {
			re.reply(m, nil, &Error{Code: CodeBadRequest, Message: a.Err.Error()})
			return false
		}
		out, err := re.handler.Join(player, body)
		re.reply(m, out, err)
	case contract.PlayerLeft:
		if player := a.Str("player"); a.Err == nil {
			re.handler.Leave(player)
		}
	case contract.PlayerMessage:
		player, name, body := a.Str("player"), a.Str("name"), a.Any("body")
		if a.Err != nil {
			re.reply(m, nil, &Error{Code: CodeBadRequest, Message: a.Err.Error()})
			return false
		}
		out, err := re.handler.Message(player, name, body)
		re.reply(m, out, err)
	case contract.Tick:
		if th, ok := re.handler.(TickHandler); ok {
			n := a.Uint("tick")
			msgs := tickMessages(a.Any("messages"))
			if a.Err == nil {
				th.Tick(n, msgs)
			}
		}
	case contract.Timer:
		if th, ok := re.handler.(TimerHandler); ok {
			id, name := a.Uint("timer"), a.Str("name")
			if a.Err == nil {
				th.Timer(id, name)
			}
		}
	case contract.RoomClosing:
		reason, _ := a.OptStr("reason")
		re.handler.Closing(reason)
		re.reply(m, nil, nil)
		return true
	default:
		re.reply(m, nil, &Error{Code: CodeNotFound, Message: "unknown event " + m.Name})
	}
	return false
}

// tickMessages reads the batched player messages of a tick.
func tickMessages(v any) []PlayerMessage {
	arr, _ := v.([]any)
	out := make([]PlayerMessage, 0, len(arr))
	for _, x := range arr {
		a := contract.ReadArgs(x)
		pm := PlayerMessage{Player: a.Str("player"), Name: a.Str("name"), Body: a.Any("body")}
		if a.Err == nil {
			out = append(out, pm)
		}
	}
	return out
}

// answerMessage is the answer to request m: a reply with body, or the
// error err. A handler error that is not an *Error is logged and reaches
// the server as an internal error.
func answerMessage(m protocol.Message, body any, err error, logger *slog.Logger) protocol.Message {
	if err == nil {
		return protocol.Message{Kind: protocol.KindReply, ReplyTo: m.ID, Target: m.Target, Body: body}
	}
	var e *Error
	if !errors.As(err, &e) {
		logger.Error("event failed", "event", m.Name, "room", m.Target.ID, "err", err)
		e = &Error{Code: CodeInternal, Message: "the game failed"}
	}
	return protocol.Message{Kind: protocol.KindError, ReplyTo: m.ID, Target: m.Target,
		Body: protocol.ErrorBody{Code: protocol.Code(e.Code), Text: e.Message}.Body()}
}

// unsendableAnswer answers request m when its answer cannot be sent, as the
// server still waits for an answer. The text is the same whatever the cause,
// which the game's log names: a value of a type that does not encode, too
// deep a nesting, or too large an answer.
func unsendableAnswer(m protocol.Message) protocol.Message {
	return protocol.Message{Kind: protocol.KindError, ReplyTo: m.ID, Target: m.Target,
		Body: protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game's answer could not be sent; see the game's log"}.Body()}
}

// resultOf reads the answer to a call: a reply's body, or an error answer
// as an *Error.
func resultOf(m protocol.Message) (any, error) {
	if m.Kind == protocol.KindError {
		eb, err := protocol.ParseError(m)
		if err != nil {
			return nil, err
		}
		return nil, &Error{Code: string(eb.Code), Message: eb.Text}
	}
	return m.Body, nil
}

// encodeForServer numbers m with id and encodes it, refusing with
// ErrUnsendable a message that does not encode or is larger than the
// server takes.
func encodeForServer(m protocol.Message, id uint64) ([]byte, error) {
	m.ID = id
	payload, err := m.Marshal()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrUnsendable, err)
	}
	if len(payload) > wire.DefaultMaxFrame {
		return nil, fmt.Errorf("%w: %d bytes, over the %d the connection carries",
			ErrUnsendable, len(payload), wire.DefaultMaxFrame)
	}
	return payload, nil
}
