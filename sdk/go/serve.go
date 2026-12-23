//go:build !wasip1

package sdk

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/netaccept"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/unixsock"
)

// Run serves game as a game process: it listens on the Unix socket named
// by MTSERVER_GAME_SOCKET, reaches the store through
// MTSERVER_STORE_SOCKET when set, and returns once SIGINT or SIGTERM
// arrives.
func Run(game Game) error {
	path := os.Getenv(contract.EnvGameSocket)
	if path == "" {
		return fmt.Errorf("sdk: %s is not set", contract.EnvGameSocket)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := unixsock.Listen(ctx, path)
	if err != nil {
		return err
	}
	srv := &Server{Game: game, StoreSocket: os.Getenv(contract.EnvStoreSocket)}
	return srv.Serve(ctx, ln)
}

// Server serves a game to the core over a listener.
type Server struct {
	Game Game
	// StoreSocket is the path of the core's store API socket; empty means
	// store calls fail with ErrNoStore.
	StoreSocket string
	// Logger receives the SDK's own events; nil means slog.Default.
	Logger *slog.Logger
	// DetachTimeout is how long rooms wait for a core to attach after the
	// core detached for a handover; zero means contract.DetachTimeout.
	DetachTimeout time.Duration
}

// Serve accepts core connections on ln, one at a time, until ctx ends,
// then closes ln and returns nil. When a connection is lost, its rooms
// close, each handler's Closing running with reason "game_lost", and the
// next connection starts with none. A core that detaches first, as it
// does when it hands over to another core, leaves the rooms open for the
// next connection to attach to, for at most DetachTimeout. An accept that
// fails, as when the process is out of file descriptors, is tried again.
//
// A handler that panics loses its own room only, which closes with reason
// "game_lost" and without a call to Closing. A panic in a goroutine the
// game started still ends the process.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	store := newSocketStore(s.Game.Info().Name, s.StoreSocket)
	defer store.close()
	h := &gameHost{game: s.Game, store: store, logger: logger, rooms: make(map[uint64]*roomWorker),
		detachTimeout: cmp.Or(s.DetachTimeout, contract.DetachTimeout)}
	defer h.stop()
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	// The loop accepts the next connection once this one has ended.
	return netaccept.Loop(ctx.Done(), ln, logger, func(c net.Conn) {
		conn := newMsgConn(c)
		stopConn := context.AfterFunc(ctx, conn.close)
		if err := h.serve(conn); err != nil && ctx.Err() == nil {
			logger.Warn("connection to the server lost", "err", err)
		}
		stopConn()
	})
}

// gameHost runs a game's rooms for the cores that connect to it, one at a
// time. Rooms belong to it rather than to one connection, so they can
// outlive a connection that detaches.
type gameHost struct {
	game          Game
	store         *Store
	logger        *slog.Logger
	detachTimeout time.Duration

	mu    sync.Mutex
	conn  *msgConn // the core's connection; nil between connections
	rooms map[uint64]*roomWorker
	// kept means the rooms wait for the next connection to attach, after
	// the last one detached; keepTimer loses them when none does in time.
	kept      bool
	keepTimer *time.Timer
	wg        sync.WaitGroup
}

// serve handles the core's messages on conn until it ends. The rooms are
// then lost, unless the core detached first.
func (h *gameHost) serve(conn *msgConn) error {
	h.mu.Lock()
	h.conn = conn
	h.mu.Unlock()
	detached := false
	defer func() {
		conn.close()
		h.mu.Lock()
		defer h.mu.Unlock()
		h.conn = nil
		if detached && len(h.rooms) > 0 {
			h.kept = true
			h.keepTimer = time.AfterFunc(h.detachTimeout, h.loseKept)
			return
		}
		h.loseLocked(nil)
	}()
	for {
		m, err := conn.read()
		if err != nil {
			return err
		}
		if h.dispatch(m) {
			detached = true
		}
	}
}

// dispatch handles one message from the core and reports whether it was
// a detach.
func (h *gameHost) dispatch(m protocol.Message) (detach bool) {
	if m.Kind == protocol.KindRequest && m.Target.Type != protocol.TargetRoom {
		switch m.Name {
		case contract.Describe:
			h.reply(m, describe(h.game), nil)
			return false
		case contract.Detach:
			h.reply(m, nil, nil)
			return true
		case contract.Attach:
			h.reply(m, h.attach(m.Body), nil)
			return false
		}
	}
	h.mu.Lock()
	if h.kept {
		// The core did not attach, so the rooms kept for it are lost.
		h.unkeepLocked()
		h.loseLocked(nil)
	}
	h.mu.Unlock()
	if m.Target.Type != protocol.TargetRoom {
		h.reply(m, nil, &Error{Code: CodeNotFound, Message: "unknown event " + m.Name})
		return false
	}
	id := m.Target.ID
	h.mu.Lock()
	w := h.rooms[id]
	if m.Name == contract.RoomCreated && w == nil {
		w = h.newWorker(id)
		h.rooms[id] = w
	}
	h.mu.Unlock()
	if w != nil && m.Kind == protocol.KindMessage && m.Name == contract.PlayerMessage {
		// One warning for each run of drops, so clients cannot drive the
		// log volume either.
		if !w.jobs.pushBelow(m, maxWaitingJobs) && w.jobs.startDropping() {
			h.logger.Warn("dropping player messages: the room has too many waiting", "room", id)
		}
		return false
	}
	if w == nil || !w.jobs.push(m) {
		h.reply(m, nil, &Error{Code: CodeNotFound, Message: "no such room"})
	}
	return false
}

// attach answers the core's attach: the rooms it names that are still
// open stay, and the others are lost. A room whose handler panicked is lost
// too, so the core closes it even when it never got the request to.
func (h *gameHost) attach(body any) map[string]any {
	want := make(map[uint64]bool)
	if ids, ok := contract.ReadArgs(body).Any("rooms").([]any); ok {
		for _, id := range ids {
			if n, ok := id.(uint64); ok {
				want[n] = true
			}
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.unkeepLocked()
	for id, w := range h.rooms {
		if w.dead.Load() {
			delete(want, id)
		}
	}
	h.loseLocked(want)
	kept := make([]any, 0, len(h.rooms))
	for id := range h.rooms {
		kept = append(kept, id)
	}
	slices.SortFunc(kept, func(a, b any) int { return cmp.Compare(a.(uint64), b.(uint64)) })
	return map[string]any{"rooms": kept}
}

func (h *gameHost) unkeepLocked() {
	h.kept = false
	if h.keepTimer != nil {
		h.keepTimer.Stop()
		h.keepTimer = nil
	}
}

// loseKept loses the rooms kept after a detach once no core attached in
// time.
func (h *gameHost) loseKept() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.kept {
		h.logger.Warn("no server attached after a detach; closing the rooms")
		h.unkeepLocked()
		h.loseLocked(nil)
	}
}

// loseLocked closes every room not in keep after its connection is lost.
func (h *gameHost) loseLocked(keep map[uint64]bool) {
	for id, w := range h.rooms {
		if !keep[id] {
			delete(h.rooms, id)
			w.jobs.push(lostJob{})
		}
	}
}

// stop loses every room and waits for the room workers.
func (h *gameHost) stop() {
	h.mu.Lock()
	h.unkeepLocked()
	h.loseLocked(nil)
	h.mu.Unlock()
	h.wg.Wait()
}

// reply answers m when it is a request: with body, or with err.
func (h *gameHost) reply(m protocol.Message, body any, err error) {
	if m.Kind != protocol.KindRequest {
		if err != nil {
			h.logger.Warn("event failed", "event", m.Name, "room", m.Target.ID, "err", err)
		}
		return
	}
	conn := h.current()
	if conn == nil {
		h.logger.Debug("answer not sent: not connected", "event", m.Name)
		return
	}
	_, _, err = conn.send(answerMessage(m, body, err, h.logger))
	if errors.Is(err, ErrUnsendable) {
		// The core is still waiting for an answer, so it gets an error.
		h.logger.Error("answer not sent", "event", m.Name, "room", m.Target.ID, "err", err)
		_, _, err = conn.send(unsendableAnswer(m))
	}
	if err != nil {
		h.logger.Debug("answer not sent", "event", m.Name, "err", err)
	}
}

// current returns the core's connection, or nil between connections.
func (h *gameHost) current() *msgConn {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.conn
}

// call implements host.
func (h *gameHost) call(ctx context.Context, room uint64, name string, body any) (any, error) {
	conn := h.current()
	if conn == nil {
		return nil, errClosed
	}
	return conn.call(ctx, protocol.Target{Type: protocol.TargetRoom, ID: room}, name, body)
}

// notify implements host.
func (h *gameHost) notify(room uint64, name string, body any) error {
	conn := h.current()
	if conn == nil {
		return errClosed
	}
	_, _, err := conn.send(protocol.Message{Kind: protocol.KindMessage,
		Target: protocol.Target{Type: protocol.TargetRoom, ID: room}, Name: name, Body: body})
	return err
}

func (h *gameHost) removeRoom(w *roomWorker) {
	h.mu.Lock()
	if h.rooms[w.room.id] == w {
		delete(h.rooms, w.room.id)
	}
	h.mu.Unlock()
}
