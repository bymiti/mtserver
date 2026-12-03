package sdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"unsafe"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
)

// A WASM build of a game is a WASI reactor module, built with
//
//	GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared
//
// Its main function never runs: an init function hands the game to
// Register, and the server calls the module's exports. The server runs one
// instance of the module per room, one event at a time, so host calls and
// store calls are answered at once, while the event is handled. They work
// only then: a goroutine left running after its event returns cannot make
// them.

// Imports from the server's host module.
//
//go:wasmimport gopher recv
func hostRecv(ptr unsafe.Pointer)

//go:wasmimport gopher send
func hostSend(ptr unsafe.Pointer, size uint32) uint32

//go:wasmimport gopher store
func hostStore(ptr unsafe.Pointer, size uint32) uint32

// module is the state of this instance: the game and its one room.
var module struct {
	game   Game
	logger *slog.Logger
	lastID uint64 // last message ID this side sent
	room   *roomEvents
	cancel context.CancelFunc
	closed bool // the room has closed; the instance takes no more events
}

// Register hands game to the server. Call it from an init function of a
// WASM build's main package.
func Register(game Game) {
	module.game = game
	module.logger = slog.Default()
}

// The server calls gopherEvent through its export, which the unused
// linter does not count as a use; this reference lets the lint of WASM
// builds see the code the export reaches.
var _ = gopherEvent

// gopherEvent handles one event from the server, of size bytes, which the
// server copies in through recv.
//
//go:wasmexport gopher_event
func gopherEvent(size uint32) {
	buf := make([]byte, size)
	if size > 0 {
		hostRecv(unsafe.Pointer(&buf[0]))
	}
	m, err := protocol.Unmarshal(buf)
	if err != nil {
		panic(fmt.Sprintf("sdk: bad event from the server: %v", err))
	}
	if module.game == nil {
		panic("sdk: no game; call sdk.Register from an init function")
	}
	switch {
	case m.Name == contract.Describe && m.Kind == protocol.KindRequest:
		wasmReply(m, describe(module.game), nil)
	case m.Target.Type != protocol.TargetRoom || module.closed ||
		(module.room != nil && module.room.room.id != m.Target.ID):
		wasmReply(m, nil, &Error{Code: CodeNotFound, Message: "no such room"})
	default:
		if module.room == nil {
			ctx, cancel := context.WithCancel(context.Background())
			module.cancel = cancel
			module.room = &roomEvents{
				game:  module.game,
				room:  &Room{id: m.Target.ID, host: wasmHost{}, store: &Store{game: module.game.Info().Name, caller: wasmStore{}}, ctx: ctx},
				reply: wasmReply,
			}
		}
		if module.room.handle(m) {
			module.closed = true
			module.cancel()
		}
	}
}

// wasmReply answers request m; other events get no answer.
func wasmReply(m protocol.Message, body any, err error) {
	if m.Kind != protocol.KindRequest {
		if err != nil {
			module.logger.Warn("event failed", "event", m.Name, "room", m.Target.ID, "err", err)
		}
		return
	}
	out := answerMessage(m, body, err, module.logger)
	_, err = exchange(hostSend, out)
	if errors.Is(err, ErrUnsendable) && out.Kind == protocol.KindReply {
		module.logger.Error("answer not sent", "event", m.Name, "room", m.Target.ID, "err", err)
		_, err = exchange(hostSend, tooLargeAnswer(m))
	}
	if err != nil {
		module.logger.Error("answer not sent", "event", m.Name, "err", err)
	}
}

// exchange sends m through the import send, and returns the server's
// answer when m is a request.
func exchange(send func(unsafe.Pointer, uint32) uint32, m protocol.Message) (protocol.Message, error) {
	payload, err := encodeForServer(m, module.lastID+1)
	if err != nil {
		return protocol.Message{}, err
	}
	module.lastID++
	size := send(unsafe.Pointer(unsafe.SliceData(payload)), uint32(len(payload)))
	if m.Kind != protocol.KindRequest {
		return protocol.Message{}, nil
	}
	if size == 0 {
		return protocol.Message{}, errors.New("sdk: the server did not answer")
	}
	buf := make([]byte, size)
	hostRecv(unsafe.Pointer(&buf[0]))
	return protocol.Unmarshal(buf)
}

// call sends request name about the room through send and returns the
// answer.
func call(send func(unsafe.Pointer, uint32) uint32, target protocol.Target, name string, body any) (any, error) {
	answer, err := exchange(send, protocol.Message{Kind: protocol.KindRequest, Target: target, Name: name, Body: body})
	if err != nil {
		return nil, err
	}
	return resultOf(answer)
}

// wasmHost makes host calls through the server's send import.
type wasmHost struct{}

func (wasmHost) call(_ context.Context, room uint64, name string, body any) (any, error) {
	return call(hostSend, protocol.Target{Type: protocol.TargetRoom, ID: room}, name, body)
}

func (wasmHost) notify(room uint64, name string, body any) error {
	_, err := exchange(hostSend, protocol.Message{Kind: protocol.KindMessage,
		Target: protocol.Target{Type: protocol.TargetRoom, ID: room}, Name: name, Body: body})
	return err
}

// wasmStore makes store API calls through the server's store import.
type wasmStore struct{}

func (wasmStore) call(_ context.Context, name string, body any) (any, error) {
	return call(hostStore, protocol.Target{}, name, body)
}

func (wasmStore) close() {}
