package sdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/unixsock"
)

// Run serves game as a game process: it listens on the Unix socket named
// by GOPHERSERVER_GAME_SOCKET, reaches the store through
// GOPHERSERVER_STORE_SOCKET when set, and returns once SIGINT or SIGTERM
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
}

// Serve accepts core connections on ln, one at a time, until ctx ends,
// then closes ln and returns nil. When a connection is lost, its rooms
// close, each handler's Closing running with reason "game_lost", and the
// next connection starts with none.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	store := newStore(s.Game.Info().Name, s.StoreSocket)
	defer store.close()
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	for {
		c, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			_ = ln.Close()
			return err
		}
		sess := &session{game: s.Game, store: store, logger: logger, conn: newMsgConn(c), rooms: make(map[uint64]*roomWorker)}
		stopConn := context.AfterFunc(ctx, sess.conn.close)
		if err := sess.serve(); err != nil && ctx.Err() == nil {
			logger.Warn("connection to the server lost", "err", err)
		}
		stopConn()
	}
}

// session serves one core connection.
type session struct {
	game   Game
	store  *Store
	logger *slog.Logger
	conn   *msgConn

	mu    sync.Mutex
	rooms map[uint64]*roomWorker
	wg    sync.WaitGroup
}

// serve handles the core's messages until the connection ends, then closes
// every room and waits for the room workers.
func (s *session) serve() error {
	defer s.wg.Wait()
	defer s.loseRooms()
	defer s.conn.close()
	for {
		m, err := s.conn.read()
		if err != nil {
			return err
		}
		s.dispatch(m)
	}
}

func (s *session) dispatch(m protocol.Message) {
	if m.Name == contract.Describe && m.Kind == protocol.KindRequest {
		info := s.game.Info()
		s.reply(m, map[string]any{
			"version": contract.Version, "name": info.Name, "game_version": info.Version,
			"state_version": info.StateVersion, "tick_ms": uint64(max(info.Tick, 0).Milliseconds()),
		}, nil)
		return
	}
	if m.Target.Type != protocol.TargetRoom {
		s.reply(m, nil, &Error{Code: CodeNotFound, Message: "unknown event " + m.Name})
		return
	}
	id := m.Target.ID
	s.mu.Lock()
	w := s.rooms[id]
	if m.Name == contract.RoomCreated && w == nil {
		w = s.newWorker(id)
		s.rooms[id] = w
	}
	s.mu.Unlock()
	if w == nil || !w.jobs.push(m) {
		s.reply(m, nil, &Error{Code: CodeNotFound, Message: "no such room"})
	}
}

// reply answers m when it is a request: with body, or with err.
func (s *session) reply(m protocol.Message, body any, err error) {
	if m.Kind != protocol.KindRequest {
		if err != nil {
			s.logger.Warn("event failed", "event", m.Name, "room", m.Target.ID, "err", err)
		}
		return
	}
	out := protocol.Message{Kind: protocol.KindReply, ReplyTo: m.ID, Target: m.Target, Body: body}
	if err != nil {
		var e *Error
		if !errors.As(err, &e) {
			s.logger.Error("event failed", "event", m.Name, "room", m.Target.ID, "err", err)
			e = &Error{Code: CodeInternal, Message: "the game failed"}
		}
		out = protocol.Message{Kind: protocol.KindError, ReplyTo: m.ID, Target: m.Target,
			Body: protocol.ErrorBody{Code: protocol.Code(e.Code), Text: e.Message}.Body()}
	}
	_, _, err = s.conn.send(out)
	if errors.Is(err, ErrUnsendable) && out.Kind == protocol.KindReply {
		// The core is still waiting for an answer, so it gets an error.
		s.logger.Error("answer not sent", "event", m.Name, "room", m.Target.ID, "err", err)
		out = protocol.Message{Kind: protocol.KindError, ReplyTo: m.ID, Target: m.Target,
			Body: protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the game's answer is too large"}.Body()}
		_, _, err = s.conn.send(out)
	}
	if err != nil {
		s.logger.Debug("answer not sent", "event", m.Name, "err", err)
	}
}

// call implements host.
func (s *session) call(ctx context.Context, room uint64, name string, body any) (any, error) {
	return s.conn.call(ctx, protocol.Target{Type: protocol.TargetRoom, ID: room}, name, body)
}

// notify implements host.
func (s *session) notify(room uint64, name string, body any) error {
	_, _, err := s.conn.send(protocol.Message{Kind: protocol.KindMessage,
		Target: protocol.Target{Type: protocol.TargetRoom, ID: room}, Name: name, Body: body})
	return err
}

// loseRooms closes every room after the connection is lost.
func (s *session) loseRooms() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.rooms {
		w.jobs.push(lostJob{})
	}
}

func (s *session) removeRoom(w *roomWorker) {
	s.mu.Lock()
	if s.rooms[w.room.id] == w {
		delete(s.rooms, w.room.id)
	}
	s.mu.Unlock()
}
