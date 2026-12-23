package gateway

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/router"
)

// udpBinding ties a session to the datagrams it sends and receives over
// UDP, beside its connection. Datagrams carry one-way messages only, and
// stay out of the session's numbering, acknowledgements and replay.
type udpBinding struct {
	id   uint64
	key  protocol.DatagramKey
	sess *session

	mu     sync.Mutex
	window protocol.ReplayWindow // sequence numbers taken from the client
	addr   netip.AddrPort        // where the client's last datagram came from
	sent   uint64                // sequence number of the last datagram sent
	pace   pacer                 // drops what the client sends too fast
}

// serveUDP reads datagrams until the socket closes.
func (s *Server) serveUDP(pc *net.UDPConn) {
	// One byte more than a datagram may hold shows an oversize one.
	buf := make([]byte, protocol.MaxDatagram+1)
	for {
		n, from, err := pc.ReadFromUDPAddrPort(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			s.cfg.Logger.Debug("udp read failed", "err", err)
			continue
		}
		if n <= protocol.MaxDatagram {
			s.datagram(buf[:n], from)
		}
	}
}

// datagram handles one datagram from a client. Anything that is not a
// fresh, authentic datagram of a live binding is dropped without an
// answer, so a forger learns nothing.
func (s *Server) datagram(b []byte, from netip.AddrPort) {
	id, ok := protocol.DatagramBinding(b)
	if !ok {
		return
	}
	s.mu.Lock()
	ub := s.bindings[id]
	s.mu.Unlock()
	if ub == nil {
		return
	}
	m, err := protocol.OpenDatagram(b, protocol.DatagramToServer, &ub.key)
	if err != nil {
		return
	}
	ub.mu.Lock()
	fresh := ub.window.Accept(m.ID)
	if fresh {
		// Only an authentic, fresh datagram moves the address, so neither
		// a forged nor a replayed one can redirect the client's datagrams.
		ub.addr = from
	}
	paced := fresh && ub.pace.allow(time.Now(), len(b))
	ub.mu.Unlock()
	if !paced {
		return
	}
	sess := ub.sess
	if m.Target.Type == protocol.TargetNone && m.Name == protocol.UDPPing {
		ub.send(s, protocol.Message{Kind: protocol.KindMessage, Name: protocol.UDPPong, Body: m.Body})
		return
	}
	if s.holding() {
		return // a datagram may be lost
	}
	err = s.router.FromClientUnreliable(sess.id, m)
	switch {
	case err == nil:
	case errors.Is(err, router.ErrNotFound):
		sess.sendError(0, m.Target, protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "no such target"})
	default:
		s.cfg.Logger.Debug("datagram dropped", "session", sess.id, "err", err)
	}
}

// send seals m as the binding's next datagram to the client and sends it.
// It reports false when the client has sent no datagram yet, so its
// address is unknown, or when m does not fit a datagram; a datagram the
// network loses still counts as sent.
func (ub *udpBinding) send(s *Server, m protocol.Message) bool {
	ub.mu.Lock()
	addr := ub.addr
	if !addr.IsValid() {
		ub.mu.Unlock()
		return false
	}
	m.ID = ub.sent + 1
	d, err := protocol.SealDatagram(protocol.DatagramToClient, ub.id, &ub.key, m)
	if err != nil {
		ub.mu.Unlock()
		if !errors.Is(err, protocol.ErrDatagramTooLarge) {
			s.cfg.Logger.Warn("sealing a datagram", "session", ub.sess.id, "err", err)
		}
		return false
	}
	ub.sent = m.ID
	ub.mu.Unlock()
	if _, err := s.udp.WriteToUDPAddrPort(d, addr); err != nil {
		s.cfg.Logger.Debug("udp write failed", "session", ub.sess.id, "err", err)
	}
	return true
}

// bindUDP answers a session's UDPBind request with a new binding, which
// replaces the session's previous one.
func (s *Server) bindUDP(sess *session, m protocol.Message) {
	if s.udp == nil {
		sess.sendError(m.ID, m.Target, protocol.ErrorBody{Code: protocol.CodeNotFound, Text: "UDP is not enabled"})
		return
	}
	ub := &udpBinding{sess: sess, pace: s.cfg.newPacer()}
	_, _ = rand.Read(ub.key[:])
	s.mu.Lock()
	for ub.id == 0 || s.bindings[ub.id] != nil {
		var b [8]byte
		_, _ = rand.Read(b[:])
		ub.id = binary.BigEndian.Uint64(b[:])
	}
	old, live := sess.setBinding(ub)
	if !live {
		s.mu.Unlock()
		return
	}
	if old != nil {
		// Binding again does not win a new allowance.
		old.mu.Lock()
		ub.pace = old.pace
		old.mu.Unlock()
		delete(s.bindings, old.id)
	}
	s.bindings[ub.id] = ub
	s.mu.Unlock()

	port := uint16(s.udp.LocalAddr().(*net.UDPAddr).Port)
	reply := protocol.Message{Kind: protocol.KindReply, ReplyTo: m.ID,
		Body: protocol.UDPBinding{ID: ub.id, Key: ub.key, Port: port}.Body()}
	if err := sess.send(reply); err != nil && !errors.Is(err, errSessionEnded) {
		s.cfg.Logger.Warn("answering udp.bind", "session", sess.id, "err", err)
	}
}

// removeBindingLocked forgets a session's binding. s.mu is held.
func (s *Server) removeBindingLocked(sess *session) {
	sess.mu.Lock()
	ub := sess.udp
	sess.mu.Unlock()
	if ub != nil && s.bindings[ub.id] == ub {
		delete(s.bindings, ub.id)
	}
}

// setBinding makes ub the session's binding, returning the one it
// replaces, unless the session has ended. The server's mu is held, so a
// session that ends meanwhile forgets ub when it leaves the server.
func (ss *session) setBinding(ub *udpBinding) (old *udpBinding, live bool) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	if ss.ended {
		return nil, false
	}
	old, ss.udp = ss.udp, ub
	return old, true
}

// sendUnreliable sends m in a datagram when the session has a binding
// whose client address is known and m fits, and reports whether it did.
func (ss *session) sendUnreliable(m protocol.Message) bool {
	ss.mu.Lock()
	ub := ss.udp
	ss.mu.Unlock()
	return ub != nil && ub.send(ss.srv, m)
}

// isUDPBind reports whether m asks the gateway itself for a binding.
func isUDPBind(m protocol.Message) bool {
	return m.Kind == protocol.KindRequest && m.Target.Type == protocol.TargetNone && m.Name == protocol.UDPBind
}
