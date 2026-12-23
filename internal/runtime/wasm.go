package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"

	"github.com/bymiti/mtserver/internal/protocol"
)

// The WASM interface between the core and a game module. The module is a
// WASI preview 1 reactor: the core runs its _initialize export once per
// instance, then hands it events through mtserver_event. Messages both ways
// are the game contract's protocol messages in the binary encoding, as on
// a game socket.
const (
	// wasmHostModule is the module name of the core's imports.
	wasmHostModule = "mtserver"
	// wasmInit starts an instance.
	wasmInit = "_initialize"
	// wasmEvent handles one event: (size i32), the event's encoded size.
	// The module reads the event with recv.
	wasmEvent = "mtserver_event"
)

// wasmPagesPerMB is how many of WebAssembly's 64 KiB memory pages make up
// one MiB.
const wasmPagesPerMB = 16

// envWASMMemory is the server's setting for Config.WASMMemoryMB, which the
// errors of a module that may need more name.
const envWASMMemory = "MTSERVER_WASM_MEMORY_MB"

// errInstanceLost reports a call to a WASM instance that trapped, exited,
// ran out of time or broke the contract, or had failed before. Its room is
// lost; the game's other rooms run on.
var errInstanceLost = errors.New("runtime: the game's WASM instance failed")

// wasmEngine is the wazero runtime the WASM games run on, with the WASI
// and host modules their instances import.
type wasmEngine struct {
	r        wazero.Runtime
	memoryMB int // the most memory of one instance, in MiB
}

// newWASMEngine starts the engine, whose instances get at most memoryMB MiB
// of memory each, compiling through cache when it is not nil.
func newWASMEngine(ctx context.Context, cache wazero.CompilationCache, memoryMB int) (*wasmEngine, error) {
	cfg := wazero.NewRuntimeConfig().
		WithCloseOnContextDone(true).
		WithMemoryLimitPages(uint32(memoryMB * wasmPagesPerMB))
	if cache != nil {
		cfg = cfg.WithCompilationCache(cache)
	}
	r := wazero.NewRuntimeWithConfig(ctx, cfg)
	if _, err := wasi_snapshot_preview1.Instantiate(ctx, r); err != nil {
		_ = r.Close(ctx)
		return nil, fmt.Errorf("runtime: WASI: %w", err)
	}
	_, err := r.NewHostModuleBuilder(wasmHostModule).
		// recv(ptr i32) copies the message waiting for the module, an
		// event or an answer, to ptr.
		NewFunctionBuilder().WithFunc(hostRecv).Export("recv").
		// send(ptr, size i32) → i32 takes a message from the module: its
		// answer to the event, or a host call. It returns the size of the
		// host call's answer, waiting for recv, or 0 when there is none.
		NewFunctionBuilder().WithFunc(hostSend).Export("send").
		// store(ptr, size i32) → i32 takes a store API request and returns
		// the size of its answer, waiting for recv.
		NewFunctionBuilder().WithFunc(hostStore).Export("store").
		Instantiate(ctx)
	if err != nil {
		_ = r.Close(ctx)
		return nil, fmt.Errorf("runtime: WASM host module: %w", err)
	}
	return &wasmEngine{r: r, memoryMB: memoryMB}, nil
}

// compile compiles a module. One that declares more memory than an instance
// may have fails.
func (e *wasmEngine) compile(ctx context.Context, code []byte) (wazero.CompiledModule, error) {
	compiled, err := e.r.CompileModule(ctx, code)
	if err != nil {
		// wazero has no error value for this case, only its text.
		if strings.Contains(err.Error(), "over limit of") {
			return nil, fmt.Errorf("compiling: the module needs more memory than the %d MiB %s allows: %w", e.memoryMB, envWASMMemory, err)
		}
		return nil, fmt.Errorf("compiling: %w", err)
	}
	return compiled, nil
}

// start starts an instance of a compiled module.
func (e *wasmEngine) start(ctx context.Context, compiled wazero.CompiledModule, cfg wazero.ModuleConfig) (api.Module, error) {
	m, err := e.r.InstantiateModule(ctx, compiled, cfg)
	if err != nil {
		// A module that cannot grow its memory while it starts exits or
		// traps like one that fails for any other reason.
		return nil, fmt.Errorf("starting an instance, which may use %d MiB of memory (%s): %w", e.memoryMB, envWASMMemory, err)
	}
	return m, nil
}

func (e *wasmEngine) close() { _ = e.r.Close(context.Background()) }

// instanceKey keys the instance an export call runs on in its context, so
// the host functions, which every instance shares, know their caller.
type instanceKey struct{}

// instanceOf returns the instance calling a host function. A module that
// calls one outside an event traps.
func instanceOf(ctx context.Context) *instance {
	in, _ := ctx.Value(instanceKey{}).(*instance)
	if in == nil {
		panic(errors.New("runtime: a host function was called outside an event"))
	}
	return in
}

func hostRecv(ctx context.Context, mod api.Module, ptr uint32) {
	in := instanceOf(ctx)
	if !mod.Memory().Write(ptr, in.inbox) {
		panic(errors.New("runtime: recv: the buffer is outside the module's memory"))
	}
	in.inbox = nil
}

func hostSend(ctx context.Context, mod api.Module, ptr, size uint32) uint32 {
	in := instanceOf(ctx)
	return in.received(readMessage(mod, ptr, size))
}

func hostStore(ctx context.Context, mod api.Module, ptr, size uint32) uint32 {
	in := instanceOf(ctx)
	m := readMessage(mod, ptr, size)
	if m.Kind != protocol.KindRequest {
		panic(fmt.Errorf("runtime: store: the module sent a %s, not a request", m.Kind))
	}
	body, err := in.g.storeCall(ctx, m.Name, m.Body)
	var eb *protocol.ErrorBody
	if err != nil {
		e := protocol.ErrorBody{Code: protocol.CodeInternal, Text: "store call failed"}
		if !errors.As(err, &e) {
			in.g.log.Error("store call failed", "call", m.Name, "err", err)
		}
		eb = &e
	}
	return in.answer(m, body, eb)
}

// readMessage reads the message the module put at ptr. A message larger
// than a game connection carries, or one that does not decode, breaks the
// contract and traps the module.
func readMessage(mod api.Module, ptr, size uint32) protocol.Message {
	if size > gameMaxFrame {
		panic(fmt.Errorf("runtime: the module sent %d bytes, over the %d a message may have", size, gameMaxFrame))
	}
	b, ok := mod.Memory().Read(ptr, size)
	if !ok {
		panic(errors.New("runtime: the message is outside the module's memory"))
	}
	// Read returns a view of the module's memory; decoded values must not
	// alias it.
	m, err := protocol.Unmarshal(bytes.Clone(b))
	if err != nil {
		panic(fmt.Errorf("runtime: bad message from the module: %w", err))
	}
	return m
}

// instance is one instance of a game's WASM module, running one room. It
// is the room's link: each event is one call of the module's event export,
// during which the module's host calls are answered at once.
type instance struct {
	g   *game
	mod api.Module
	fn  api.Function // the event export

	mu     sync.Mutex // one event at a time
	room   *room      // the room it runs, once open
	roomID uint64
	lastID uint64 // last message ID the core sent the module
	lost   bool

	// State of the event being handled, read by the host functions.
	wake    <-chan struct{}   // closed when the event runs out of time
	inbox   []byte            // what recv copies next
	request uint64            // ID of the request being handled, or 0
	reply   *protocol.Message // the module's answer to it
}

// open makes the instance the link of room r, which it loses if it fails.
func (in *instance) open(r *room) {
	in.mu.Lock()
	in.room = r
	in.mu.Unlock()
}

// call implements link.
func (in *instance) call(ctx context.Context, target protocol.Target, name string, body any) (any, error) {
	return in.event(ctx, protocol.Message{Kind: protocol.KindRequest, Target: target, Name: name, Body: body})
}

// notify implements link. It waits for the module to handle the message.
func (in *instance) notify(target protocol.Target, name string, body any) error {
	ctx, cancel := context.WithTimeout(context.Background(), in.g.rt.cfg.CallTimeout)
	defer cancel()
	_, err := in.event(ctx, protocol.Message{Kind: protocol.KindMessage, Target: target, Name: name, Body: body})
	return err
}

// event hands m to the module and returns its answer when m is a request.
// A failed call stops the instance and loses its room.
func (in *instance) event(ctx context.Context, m protocol.Message) (any, error) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.lost {
		return nil, errInstanceLost
	}
	m.ID = in.lastID + 1
	payload, err := encodeForGame(m)
	if err != nil {
		return nil, err
	}
	in.lastID = m.ID
	in.wake, in.inbox, in.reply, in.request = ctx.Done(), payload, nil, 0
	if m.Kind == protocol.KindRequest {
		in.request = m.ID
	}
	_, err = in.fn.Call(context.WithValue(ctx, instanceKey{}, in), uint64(len(payload)))
	reply := in.reply
	in.wake, in.inbox, in.reply, in.request = nil, nil, nil, 0
	if err != nil {
		in.fail(err)
		return nil, fmt.Errorf("%w: %w", errInstanceLost, err)
	}
	switch {
	case m.Kind != protocol.KindRequest:
		return nil, nil
	case reply == nil:
		err := fmt.Errorf("runtime: the game did not answer %s", m.Name)
		in.fail(err)
		return nil, fmt.Errorf("%w: %w", errInstanceLost, err)
	case reply.Kind == protocol.KindError:
		e, err := protocol.ParseError(*reply)
		if err != nil {
			return nil, fmt.Errorf("runtime: bad error from game: %w", err)
		}
		return nil, e
	}
	return reply.Body, nil
}

// sleep is the instance's WASI sleep, which a guest's timers and sleeps
// wait in. It ends early when the event runs out of time, so the instance
// is stopped at its call timeout even while it sleeps: wazero stops a
// guest whose context has ended only while the guest's own code runs.
func (in *instance) sleep(ns int64) {
	t := time.NewTimer(time.Duration(ns))
	defer t.Stop()
	select {
	case <-t.C:
	case <-in.wake:
	}
}

// received handles a message the module sent during an event: its answer
// to the event, or a host call, whose answer it returns the size of.
func (in *instance) received(m protocol.Message) uint32 {
	switch m.Kind {
	case protocol.KindReply, protocol.KindError:
		if in.request == 0 || m.ReplyTo != in.request || in.reply != nil {
			panic(fmt.Errorf("runtime: the module answered %d, which waits for no answer", m.ReplyTo))
		}
		in.reply = &m
		return 0
	case protocol.KindRequest, protocol.KindMessage:
		var r *room
		if m.Target.Type == protocol.TargetRoom && m.Target.ID == in.roomID {
			r = in.room
		}
		body, eb := in.g.hostCall(r, m)
		if m.Kind != protocol.KindRequest {
			return 0
		}
		return in.answer(m, body, eb)
	}
	panic(fmt.Errorf("runtime: the module sent a %s message", m.Kind))
}

// answer puts the answer to the module's request m in the inbox and
// returns its size.
func (in *instance) answer(m protocol.Message, body any, eb *protocol.ErrorBody) uint32 {
	out := protocol.Message{Kind: protocol.KindReply, ReplyTo: m.ID, Target: m.Target, Body: body}
	if eb != nil {
		out = protocol.Message{Kind: protocol.KindError, ReplyTo: m.ID, Target: m.Target, Body: eb.Body()}
	}
	out.ID = in.lastID + 1
	payload, err := encodeForGame(out)
	if err != nil {
		// Only a store value can be too large; the module gets an error.
		in.g.log.Warn("answer to the module not sent", "call", m.Name, "room", in.roomID, "err", err)
		out = protocol.Message{Kind: protocol.KindError, ID: out.ID, ReplyTo: m.ID, Target: m.Target,
			Body: protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the answer is too large"}.Body()}
		if payload, err = out.Marshal(); err != nil {
			panic(err)
		}
	}
	in.lastID = out.ID
	in.inbox = payload
	return uint32(len(payload))
}

// fail stops the instance after a failed call and loses its room.
func (in *instance) fail(err error) {
	in.lost = true
	in.g.log.Warn("WASM instance failed; its room is lost", "room", in.roomID, "err", err)
	_ = in.mod.Close(context.Background())
	if in.room != nil {
		in.room.lose()
	}
}

// close stops the instance, which takes no more events.
func (in *instance) close() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.lost = true
	_ = in.mod.Close(context.Background())
}
