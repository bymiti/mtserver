package gateway

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/goforgames/gopherserver/internal/bus"
	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/router"
	"github.com/goforgames/gopherserver/internal/transport"
)

// Server is the gateway. It accepts connections, runs the handshake, keeps
// sessions and passes their messages to and from the router.
type Server struct {
	cfg    Config
	router *router.Router

	mu       sync.Mutex
	closing  bool
	conns    map[*conn]struct{}
	sessions map[string]*session
	wg       sync.WaitGroup // every goroutine the server starts
	connWG   sync.WaitGroup // connections still being served
}

// New returns a gateway configured by cfg.
func New(cfg Config) (*Server, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Server{
		cfg:      cfg,
		router:   router.New(cfg.Bus),
		conns:    make(map[*conn]struct{}),
		sessions: make(map[string]*session),
	}, nil
}

// Serve accepts clients on the TCP listener and the WebSocket listener,
// either of which may be nil, until ctx ends or a listener fails. It then
// shuts down gracefully: it stops accepting, sends every client a bye that
// asks it to resume later, waits up to Config.ShutdownTimeout for those to
// go out and drops whatever is left. Serve closes both listeners. It returns
// nil after a shutdown caused by ctx, or the listener's error.
func (s *Server) Serve(ctx context.Context, tcp, ws net.Listener) error {
	if tcp == nil && ws == nil {
		return errors.New("gateway: no listener to serve")
	}
	errc := make(chan error, 2)
	var httpSrv *http.Server
	if tcp != nil {
		s.goTracked(func() { errc <- s.acceptTCP(tcp) })
	}
	if ws != nil {
		httpSrv = &http.Server{
			Handler:           http.HandlerFunc(s.serveWebSocket),
			ReadHeaderTimeout: s.cfg.HandshakeTimeout,
		}
		s.goTracked(func() {
			if err := httpSrv.Serve(ws); !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("gateway: websocket listener: %w", err)
				return
			}
			errc <- nil
		})
	}

	var err error
	select {
	case <-ctx.Done():
	case err = <-errc:
	}
	s.shutdown(tcp, httpSrv)
	return err
}

// acceptTCP serves TCP connections until the listener closes. It returns
// nil once shutdown closed the listener.
func (s *Server) acceptTCP(ln net.Listener) error {
	for {
		c, err := ln.Accept()
		if err != nil {
			if s.isClosing() {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				time.Sleep(50 * time.Millisecond)
				continue
			}
			return fmt.Errorf("gateway: tcp listener: %w", err)
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		t := transport.NewStream(c)
		if !s.goTracked(func() { s.serveConn(t) }) {
			_ = t.Close()
		}
	}
}

func (s *Server) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	wc, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: s.cfg.WebSocketOrigins})
	if err != nil {
		s.cfg.Logger.Debug("websocket upgrade failed", "remote", r.RemoteAddr, "err", err)
		return
	}
	// The handler runs for the connection's whole life, so the server's own
	// tracking, not net/http's, covers it after the upgrade.
	s.serveConn(transport.NewWebSocket(wc, r.RemoteAddr))
}

// shutdown runs the graceful stop described on Serve.
func (s *Server) shutdown(tcp net.Listener, httpSrv *http.Server) {
	s.mu.Lock()
	s.closing = true
	conns := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	if tcp != nil {
		_ = tcp.Close()
	}
	if httpSrv != nil {
		_ = httpSrv.Close()
	}

	bye, _ := protocol.Bye{Reason: "shutdown", Resume: true}.Message()
	byePayload, _ := bye.Marshal()
	for _, c := range conns {
		c.closeWith(byePayload)
	}
	done := make(chan struct{})
	go func() {
		s.connWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(s.cfg.ShutdownTimeout):
		s.cfg.Logger.Warn("shutdown timed out; dropping clients")
		for _, c := range conns {
			c.kill()
		}
		<-done
	}

	// The sessions stay in Redis until their tokens expire; their in-memory
	// state ends here.
	s.mu.Lock()
	sessions := make([]*session, 0, len(s.sessions))
	for _, ss := range s.sessions {
		sessions = append(sessions, ss)
	}
	s.mu.Unlock()
	for _, ss := range sessions {
		ss.stop()
	}
	s.wg.Wait()
}

func (s *Server) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// goTracked runs fn in a goroutine that shutdown waits for. Once shutdown
// has begun nothing new starts, so every Add happens before the final Wait;
// it reports whether fn was started.
func (s *Server) goTracked(fn func()) bool {
	if !s.enter() {
		return false
	}
	go func() {
		defer s.wg.Done()
		fn()
	}()
	return true
}

// enter registers work that shutdown waits for, or refuses it once
// shutdown has begun. A caller that gets true calls s.wg.Done when done.
func (s *Server) enter() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.wg.Add(1)
	return true
}

// addConn registers c, or refuses it during shutdown.
func (s *Server) addConn(c *conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.conns[c] = struct{}{}
	s.connWG.Add(1)
	return true
}

func (s *Server) removeConn(c *conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
	s.connWG.Done()
}

func (s *Server) lookupSession(id string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[id]
}

func (s *Server) removeSession(ss *session) {
	s.mu.Lock()
	if s.sessions[ss.id] == ss {
		delete(s.sessions, ss.id)
	}
	s.mu.Unlock()
}

// newSessionID returns a random URL-safe session ID.
func newSessionID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// storeContext bounds one call to Redis or the bus.
func (s *Server) storeContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.cfg.WriteTimeout)
}

// newSession creates a session for a client that accepts frames up to
// writeMax bytes, with token as its first resume token.
func (s *Server) newSession(writeMax int, token []byte) (*session, error) {
	id := newSessionID()
	ctx, cancel := s.storeContext()
	defer cancel()
	if err := s.cfg.Sessions.Create(ctx, id, token, s.cfg.attachedTTL()); err != nil {
		return nil, err
	}
	sub, err := s.cfg.Bus.Subscribe(bus.Session(id), s.cfg.SessionBuffer)
	if err != nil {
		s.deleteToken(id)
		return nil, err
	}
	ss := &session{srv: s, id: id, sub: sub, writeMax: writeMax}

	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		sub.Close()
		s.deleteToken(id)
		return nil, errors.New("gateway: shutting down")
	}
	s.sessions[id] = ss
	s.wg.Add(1)
	s.mu.Unlock()
	go func() {
		defer s.wg.Done()
		ss.pump()
	}()
	return ss, nil
}

func (s *Server) deleteToken(id string) {
	ctx, cancel := s.storeContext()
	defer cancel()
	if err := s.cfg.Sessions.Delete(ctx, id); err != nil {
		s.cfg.Logger.Warn("deleting session token", "session", id, "err", err)
	}
}

func (s *Server) touchToken(id string, ttl time.Duration) {
	ctx, cancel := s.storeContext()
	defer cancel()
	if err := s.cfg.Sessions.Touch(ctx, id, ttl); err != nil {
		s.cfg.Logger.Warn("refreshing session token", "session", id, "err", err)
	}
}
