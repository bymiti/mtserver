package gateway

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/netaccept"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/router"
	"github.com/bymiti/mtserver/internal/transport"
)

// Server is the gateway. It accepts connections, runs the handshake, keeps
// sessions and passes their messages to and from the router.
type Server struct {
	cfg    Config
	router *router.Router

	// udp is the datagram socket Serve reads, or nil without one.
	udp *net.UDPConn

	// done is closed once shutdown begins.
	done chan struct{}

	mu       sync.Mutex
	closing  bool
	slots    int // connections taken by takeSlot
	conns    map[*conn]struct{}
	sessions map[string]*session
	bindings map[uint64]*udpBinding // by binding ID
	wg       sync.WaitGroup         // every goroutine the server starts
	connWG   sync.WaitGroup         // connections still being served

	// replayHeld is the payload bytes every live session holds for replay.
	replayHeld atomic.Int64
	// trimMu is held by the one goroutine that ends sessions to bring
	// replayHeld down.
	trimMu sync.Mutex

	originWarn logLimit // for refused WebSocket origins

	// restoreMu serializes restoring saved sessions, so two resumes of one
	// session cannot both build it.
	restoreMu sync.Mutex

	// holdMu is held for reading while a client message is counted and
	// routed, and for writing while Hold sets held.
	holdMu sync.RWMutex
	held   bool
	// saved lists the sessions shutdown saved for their clients to
	// resume.
	saved []string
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
		done:     make(chan struct{}),
		conns:    make(map[*conn]struct{}),
		sessions: make(map[string]*session),
		bindings: make(map[uint64]*udpBinding),
	}, nil
}

// Listeners are the sockets a Server serves clients on. Any may be nil,
// but not all of them.
type Listeners struct {
	TCP       net.Listener
	WebSocket net.Listener
	// UDP carries datagrams for sessions that bind to it over one of the
	// others; it serves no session on its own.
	UDP *net.UDPConn
}

// Serve accepts clients on the TCP and WebSocket listeners and reads
// datagrams on the UDP socket until ctx ends or a listener fails. It then
// shuts down gracefully: it stops accepting, saves each session's state to
// Redis, sends every client a bye that asks it to resume later, waits up to
// Config.ShutdownTimeout for those to go out and drops whatever is left.
// Serve closes every listener. It returns nil after a shutdown caused by
// ctx, or the listener's error. Serve runs once per Server.
func (s *Server) Serve(ctx context.Context, l Listeners) error {
	tcp, ws := l.TCP, l.WebSocket
	if tcp == nil && ws == nil {
		if l.UDP != nil {
			_ = l.UDP.Close()
		}
		return errors.New("gateway: no TCP or WebSocket listener to serve")
	}
	if l.UDP != nil {
		s.mu.Lock()
		s.udp = l.UDP
		s.mu.Unlock()
		if !s.goTracked(func() { s.serveUDP(l.UDP) }) {
			_ = l.UDP.Close()
		}
	}
	errc := make(chan error, 2)
	var httpSrv *http.Server
	if tcp != nil {
		s.goTracked(func() { errc <- s.acceptTCP(tcp) })
	}
	if ws != nil {
		httpSrv = &http.Server{
			Handler: http.HandlerFunc(s.serveHTTP),
			// These bound every plain HTTP connection: one that is slow to
			// send its request or its body, one left idle and one that does
			// not read its answer. An upgraded connection leaves them behind.
			ReadTimeout:    s.cfg.HandshakeTimeout,
			WriteTimeout:   s.cfg.WriteTimeout,
			MaxHeaderBytes: maxHeaderBytes,
			ErrorLog:       slog.NewLogLogger(s.cfg.Logger.Handler(), slog.LevelWarn),
		}
		s.goTracked(func() {
			if err := httpSrv.Serve(newLimitListener(ws, s.cfg.MaxConns)); !errors.Is(err, http.ErrServerClosed) {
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
	s.shutdown(tcp, httpSrv, l.UDP)
	return err
}

// acceptTCP serves TCP connections until the listener closes. It returns
// nil once shutdown closed the listener.
func (s *Server) acceptTCP(ln net.Listener) error {
	err := netaccept.Loop(s.done, ln, s.cfg.Logger, func(c net.Conn) {
		if !s.takeSlot() {
			s.cfg.Logger.Debug("connection refused: the server has its most connections", "remote", c.RemoteAddr())
			_ = c.Close()
			return
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		t := transport.NewStream(c)
		if !s.goTracked(func() {
			defer s.freeSlot()
			pace := s.cfg.newPacer()
			s.serveConn(t, &pace)
		}) {
			s.freeSlot()
			_ = t.Close()
		}
	})
	if err != nil {
		return fmt.Errorf("gateway: tcp listener: %w", err)
	}
	return nil
}

const (
	// healthPath answers whether the server takes clients. Every other
	// path is the WebSocket endpoint.
	healthPath = "/healthz"
	// maxHeaderBytes bounds the headers of an HTTP request.
	maxHeaderBytes = 16 << 10
)

// serveHTTP answers a request on the WebSocket listener.
func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	get := r.Method == http.MethodGet || r.Method == http.MethodHead
	if get && r.URL.Path == healthPath && r.Header.Get("Upgrade") == "" {
		s.serveHealth(w)
		return
	}
	s.serveWebSocket(w, r)
}

// serveHealth answers 200 while the server takes client messages, and 503
// once it holds them for a successor or shuts down.
func (s *Server) serveHealth(w http.ResponseWriter) {
	if s.isClosing() || s.holding() {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok\n"))
}

func (s *Server) serveWebSocket(w http.ResponseWriter, r *http.Request) {
	// net/http starts this goroutine, and Close does not wait for it, so
	// the server tracks it itself.
	if !s.enter() {
		http.Error(w, "shutting down", http.StatusServiceUnavailable)
		return
	}
	defer s.wg.Done()
	if !s.takeSlot() {
		s.cfg.Logger.Debug("connection refused: the server has its most connections", "remote", r.RemoteAddr)
		http.Error(w, "the server is full", http.StatusServiceUnavailable)
		return
	}
	defer s.freeSlot()
	sw := &statusWriter{ResponseWriter: w, bytes: s.cfg.newExcessPacer().bytes}
	pace := s.cfg.newPacer()
	// The library answers control frames inside a read, so the reader never
	// sees them. They are held to the client's pace here.
	control := func(ctx context.Context, payload []byte) bool {
		return pause(ctx, pace.take(time.Now(), len(payload)))
	}
	wc, err := websocket.Accept(sw, r, &websocket.AcceptOptions{
		OriginPatterns: s.cfg.WebSocketOrigins,
		OnPingReceived: control,
		OnPongReceived: func(ctx context.Context, payload []byte) { control(ctx, payload) },
	})
	if err != nil {
		s.logRefusedUpgrade(r, sw.status, err)
		return
	}
	s.serveConn(transport.NewWebSocket(wc, r.RemoteAddr), &pace)
}

// originWarnEvery is the shortest gap between two warnings about a refused
// browser origin.
const originWarnEvery = time.Minute

// logRefusedUpgrade logs an upgrade that Accept answered with status. A
// refused browser origin is the only thing it forbids. The operator has to
// allow it, so that is a warning, but at most one a minute for the whole
// server, as anyone can cause it.
func (s *Server) logRefusedUpgrade(r *http.Request, status int, err error) {
	if status == http.StatusForbidden && s.originWarn.allow(time.Now(), originWarnEvery) {
		s.cfg.Logger.Warn("a page's origin may not open a WebSocket; if it is yours, add it to MTSERVER_WS_ORIGINS",
			"origin", r.Header.Get("Origin"), "host", r.Host, "remote", r.RemoteAddr)
		return
	}
	s.cfg.Logger.Debug("websocket upgrade failed", "remote", r.RemoteAddr, "err", err)
}

// statusWriter keeps the status a handler answered with, and holds a
// connection that is upgraded to a byte rate.
type statusWriter struct {
	http.ResponseWriter
	status int
	bytes  bucket
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// Hijack lets the upgrade take over the connection.
func (w *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &pacedConn{Conn: c, ctx: ctx, cancel: cancel, bytes: w.bytes}, rw, nil
}

// shutdown runs the graceful stop described on Serve. Each session's state
// is saved to Redis before its client gets the bye, so a client that
// resumes on the next server at once finds it there.
func (s *Server) shutdown(tcp net.Listener, httpSrv *http.Server, udp *net.UDPConn) {
	s.mu.Lock()
	s.closing = true
	close(s.done)
	conns := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	sessions := make([]*session, 0, len(s.sessions))
	for _, ss := range s.sessions {
		sessions = append(sessions, ss)
	}
	s.mu.Unlock()

	if tcp != nil {
		_ = tcp.Close()
	}
	if httpSrv != nil {
		_ = httpSrv.Close()
	}
	if udp != nil {
		_ = udp.Close()
	}

	bye, _ := protocol.Bye{Reason: "shutdown", Resume: true}.Message()
	byePayload, _ := bye.Marshal()
	var stops sync.WaitGroup
	for _, ss := range sessions {
		stops.Go(func() {
			if c := ss.stop(); c != nil {
				c.closeWith(byePayload)
			}
		})
	}
	stops.Wait()
	// Every connection with a session has its bye by now; this drops the
	// ones still in their handshake.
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
	s.wg.Wait()
}

// Hold stops taking client messages, before a server that takes over
// from this one starts. From now on a session message is neither counted
// nor routed, so its client sends it again after resuming, and datagrams
// from clients are dropped. Hold returns once every message counted so
// far has reached the bus. Heartbeats still flow, and sessions still
// deliver what is sent to them.
func (s *Server) Hold() {
	s.holdMu.Lock()
	s.held = true
	s.holdMu.Unlock()
}

func (s *Server) holding() bool {
	s.holdMu.RLock()
	defer s.holdMu.RUnlock()
	return s.held
}

// SavedSessions returns the IDs of the sessions Serve saved at shutdown for
// their clients to resume, for a server that takes over to Restore.
func (s *Server) SavedSessions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.saved)
}

// Restore takes over the sessions a stopped server saved, before any of
// their clients resume: each comes back detached, keeping what is sent to
// it for its client, and ends as usual when its client does not resume
// within ResumeWindow. A session that is no longer saved is skipped. Call
// it before Serve.
func (s *Server) Restore(ids []string) {
	s.restoreMu.Lock()
	defer s.restoreMu.Unlock()
	for _, id := range ids {
		if s.lookupSession(id) != nil {
			continue
		}
		ctx, cancel := s.storeContext()
		saved, err := s.cfg.Sessions.TakeState(ctx, id)
		cancel()
		if err != nil {
			s.cfg.Logger.Warn("taking saved session state", "session", id, "err", err)
			continue
		}
		if saved == nil {
			continue
		}
		st, err := unmarshalState(saved)
		if err != nil {
			s.cfg.Logger.Error("reading saved session state", "session", id, "err", err)
			continue
		}
		if _, err := s.startSession(id, st.writeMax, &st); err != nil {
			s.saveRawState(id, saved)
			s.cfg.Logger.Error("restoring a session", "session", id, "err", err)
		}
	}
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

// SessionLive reports whether session id is live on this server. A
// session leaves before Config.SessionEnded is called for it, so a caller
// that records the session first and then finds it live will hear of its
// end.
func (s *Server) SessionLive(id string) bool {
	return s.lookupSession(id) != nil
}

// Sessions returns the IDs of the sessions live on this server, attached
// to a connection or waiting for their client to resume.
func (s *Server) Sessions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Collect(maps.Keys(s.sessions))
}

func (s *Server) removeSession(ss *session) {
	s.mu.Lock()
	if s.sessions[ss.id] == ss {
		delete(s.sessions, ss.id)
	}
	s.removeBindingLocked(ss)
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
// writeMax bytes, with token as its first resume token. It fails with
// errServerFull when the server holds its most sessions.
func (s *Server) newSession(writeMax int, token []byte) (*session, error) {
	if s.full() { // startSession checks again; this spares Redis the work
		return nil, errServerFull
	}
	id := newSessionID()
	ctx, cancel := s.storeContext()
	defer cancel()
	if err := s.cfg.Sessions.Create(ctx, id, token, s.cfg.attachedTTL()); err != nil {
		return nil, err
	}
	ss, err := s.startSession(id, writeMax, nil)
	if err != nil {
		s.deleteToken(id)
		return nil, err
	}
	return ss, nil
}

// startSession subscribes session id to the bus, registers it and starts
// its pump. A session restored from st starts detached, with its resume
// window running, and is taken in even when the server is full.
func (s *Server) startSession(id string, writeMax int, st *sessionState) (*session, error) {
	sub, err := s.cfg.Bus.Subscribe(bus.Session(id), s.cfg.SessionBuffer)
	if err != nil {
		return nil, err
	}
	ss := &session{srv: s, id: id, sub: sub, writeMax: writeMax, pumpDone: make(chan struct{})}

	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		sub.Close()
		return nil, errShuttingDown
	}
	if st == nil && len(s.sessions) >= s.cfg.MaxSessions {
		s.mu.Unlock()
		sub.Close()
		return nil, errServerFull
	}
	if st != nil {
		ss.mu.Lock()
		ss.restoreStateLocked(*st)
		ss.startExpiryLocked()
		ss.mu.Unlock()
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

func (s *Server) full() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions) >= s.cfg.MaxSessions
}

// errServerFull reports a new session past Config.MaxSessions.
var errServerFull = errors.New("gateway: the server holds its most sessions")

// errShuttingDown reports a session that cannot start because the server
// is shutting down.
var errShuttingDown = errors.New("gateway: shutting down")

// errResumeRejected is the one answer to a resume whose session is unknown,
// expired or holds another token, so a client without the token learns
// nothing about the session.
var errResumeRejected = fail(protocol.CodeResumeRejected, "unknown or expired session, or wrong token")

// claimSession checks presented against session id's token and makes next
// its pending token. It returns the session, restoring it from the state a
// stopped server saved when no session of that ID is in memory.
func (s *Server) claimSession(id string, presented, next []byte, writeMax int) (*session, *fatal) {
	if sess := s.lookupSession(id); sess != nil {
		if _, f := s.rotate(id, presented, next, false); f != nil {
			return nil, f
		}
		return sess, nil
	}
	s.restoreMu.Lock()
	defer s.restoreMu.Unlock()
	if sess := s.lookupSession(id); sess != nil { // restored by a racing resume
		if _, f := s.rotate(id, presented, next, false); f != nil {
			return nil, f
		}
		return sess, nil
	}
	saved, f := s.rotate(id, presented, next, true)
	if f != nil {
		return nil, f
	}
	if saved == nil {
		return nil, errResumeRejected
	}
	st, err := unmarshalState(saved)
	if err != nil {
		s.cfg.Logger.Error("reading saved session state", "session", id, "err", err)
		return nil, errResumeRejected
	}
	sess, err := s.startSession(id, writeMax, &st)
	if err != nil {
		// The claim took the state out of Redis; put it back, so the
		// session can still be resumed with the token just presented.
		s.saveRawState(id, saved)
		if errors.Is(err, errShuttingDown) {
			return nil, dropped // the client resumes on the next server
		}
		s.cfg.Logger.Error("restoring a session", "session", id, "err", err)
		return nil, fail(protocol.CodeInternal, "the session could not be resumed")
	}
	s.cfg.Logger.Debug("session restored", "session", id)
	return sess, nil
}

// rotate runs SessionStore.Rotate and turns its failure into the answer for
// the client.
func (s *Server) rotate(id string, presented, next []byte, claim bool) ([]byte, *fatal) {
	ctx, cancel := s.storeContext()
	defer cancel()
	saved, err := s.cfg.Sessions.Rotate(ctx, id, presented, next, s.cfg.attachedTTL(), claim)
	switch {
	case errors.Is(err, ErrTokenMismatch):
		return nil, errResumeRejected
	case err != nil:
		s.cfg.Logger.Error("rotating a session token", "session", id, "err", err)
		return nil, fail(protocol.CodeInternal, "the session could not be resumed")
	}
	return saved, nil
}

// saveState stores a stopped session's state for the next server.
func (s *Server) saveState(id string, st sessionState) {
	b, err := st.marshal()
	if err != nil {
		s.cfg.Logger.Warn("saving session state; the session cannot be resumed", "session", id, "err", err)
		return
	}
	s.saveRawState(id, b)
}

// saveRawState stores encoded session state for the next server.
func (s *Server) saveRawState(id string, state []byte) {
	ctx, cancel := s.storeContext()
	defer cancel()
	if err := s.cfg.Sessions.SaveState(ctx, id, state); err != nil {
		s.cfg.Logger.Warn("saving session state; the session cannot be resumed", "session", id, "err", err)
	}
}

// confirmToken makes token, sent to c's client in a resumed reply, the
// session's only token once the client has used the connection.
func (s *Server) confirmToken(sess *session, c *conn, token []byte) {
	if !sess.attachedTo(c) {
		return
	}
	ctx, cancel := s.storeContext()
	defer cancel()
	if err := s.cfg.Sessions.Confirm(ctx, sess.id, token); err != nil {
		s.cfg.Logger.Warn("confirming session token", "session", sess.id, "err", err)
	}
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
