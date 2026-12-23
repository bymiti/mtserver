package storeapi

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/netaccept"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/store"
	"github.com/bymiti/mtserver/internal/transport"
)

// callTimeout bounds one store call. A call that has started finishes, and
// is answered, even while the server shuts down.
const callTimeout = 30 * time.Second

// Server answers store API requests with a store.
type Server struct {
	store  *store.Store
	logger *slog.Logger
}

// NewServer returns a server for st that logs to logger.
func NewServer(st *store.Store, logger *slog.Logger) *Server {
	return &Server{store: st, logger: logger}
}

// Serve accepts connections on ln until ctx ends, then closes ln, stops
// reading requests, waits for the calls already started to be answered and
// returns nil. An accept that fails, such as for want of file descriptors, is
// tried again; Serve returns an error only when something else closes ln.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	// The loop can see ctx end before stop's function has run, and calling
	// stop then may keep it from running at all.
	defer func() {
		stop()
		_ = ln.Close()
	}()
	return netaccept.Loop(ctx.Done(), ln, s.logger, func(c net.Conn) {
		wg.Go(func() { s.serveConn(ctx, c) })
	})
}

// serveConn answers the requests on one connection, one at a time and in
// order, until the peer leaves, sends something other than a request, or
// ctx ends.
func (s *Server) serveConn(ctx context.Context, c net.Conn) {
	conn := transport.NewStream(c)
	defer func() { _ = conn.Close() }()
	var lastID uint64 // last ID this side sent
	for {
		payload, err := conn.Read(ctx)
		if err != nil {
			return
		}
		m, err := protocol.Unmarshal(payload)
		if err != nil {
			s.fail(conn, protocol.CodeBadFrame, err.Error())
			return
		}
		if m.Kind != protocol.KindRequest {
			s.fail(conn, protocol.CodeProtocolViolation, "only requests are accepted")
			return
		}

		callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		body, err := s.call(callCtx, m.Name, m.Body)
		cancel()

		lastID++
		reply := protocol.Message{Kind: protocol.KindReply, ID: lastID, ReplyTo: m.ID, Body: body}
		if err != nil {
			reply = protocol.Message{Kind: protocol.KindError, ID: lastID, ReplyTo: m.ID, Body: s.errorBody(m.Name, err).Body()}
		}
		out, err := reply.Marshal()
		if err != nil {
			s.logger.Error("store api: encoding reply", "name", m.Name, "err", err)
			return
		}
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), callTimeout)
		err = conn.Write(wctx, out)
		cancel()
		if err != nil {
			return
		}
	}
}

// Call answers one store API request in process, for a game that reaches
// the store through its host rather than the socket. It returns the reply
// body, or a protocol.ErrorBody as the error.
func (s *Server) Call(ctx context.Context, name string, body any) (any, error) {
	out, err := s.call(ctx, name, body)
	if err != nil {
		return nil, s.errorBody(name, err)
	}
	return out, nil
}

// fail sends a fatal error that belongs to the connection.
func (s *Server) fail(conn transport.Conn, code protocol.Code, text string) {
	m, err := protocol.NewError(0, 0, protocol.ErrorBody{Code: code, Text: truncate(text)})
	if err != nil {
		return
	}
	out, err := m.Marshal()
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = conn.Write(ctx, out)
}

// errorBody turns a failed call into the error the peer gets.
func (s *Server) errorBody(name string, err error) protocol.ErrorBody {
	var e protocol.ErrorBody
	switch {
	case errors.As(err, &e):
		return e
	case errors.Is(err, store.ErrNotFound):
		return protocol.ErrorBody{Code: protocol.CodeNotFound, Text: truncate(err.Error())}
	case errors.Is(err, store.ErrInvalid):
		return protocol.ErrorBody{Code: protocol.CodeBadRequest, Text: truncate(err.Error())}
	}
	s.logger.Error("store api call failed", "name", name, "err", err)
	return protocol.ErrorBody{Code: protocol.CodeInternal, Text: "store call failed"}
}

func truncate(s string) string {
	if len(s) <= protocol.MaxErrorTextLen {
		return s
	}
	return strings.ToValidUTF8(s[:protocol.MaxErrorTextLen], "")
}
