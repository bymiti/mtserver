package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"syscall"
	"time"

	"github.com/bymiti/mtserver/internal/runtime"
	"github.com/bymiti/mtserver/pkg/wire"
)

// A core update hands everything over on the handover socket. The new core
// connects and sends one byte, the handover format it reads. The old core
// answers one byte: 0 refuses, and it carries on serving; 1 accepts, and it
// stops taking client messages, freezes its rooms and saves its sessions.
// It then sends an 8-byte big-endian length with its listening sockets
// attached as SCM_RIGHTS, and that many bytes of the binary encoding: a
// map with sockets (their names, in the order attached), sessions (the IDs
// it saved, joined by runtime.PackRecords) and runtime
// (runtime.Handover.Value).
//
// The new core reads everything and builds itself, and only then sends
// one byte, 1, saying it is ready. The old core answers that with one
// byte, 1, and exits; the new core serves once it has read it. Either
// core that sees anything else, or the socket closing, does not serve on
// that handover: the new core exits, and the old core, which has then
// sent no answer, takes back what it handed over and serves again. So at
// most one core serves, and the old one does unless the new one is ready.
//
// This byte is the only check made before the old core freezes. A change to
// what a handover carries must therefore raise it: to the format of
// runtime.Handover.Value, to the gateway's saved session state, or to
// contract.Version, which the game processes that keep running must match.
const handoverFormat byte = 3

// A game process keeps its rooms for contract.DetachTimeout, 60 s, after the
// old core detaches from it. A game that answers at once detaches as the
// freeze begins, so in the worst case it then waits for:
//
//	15 s  freezeBudget, used up by a game that hangs
//	 5 s  the slowest end of a freeze out of time: a last second for the
//	      detach and one more before the process is killed, or 5 s for a
//	      write to a full socket or a version that was still starting
//	10 s  the gateway's shutdown, when a client does not read its bye
//
// That is 30 s. The other 30 s are for sending the handover, building the
// next core and attaching, which take well under a second unless something
// else is wrong. The next core adopts its games side by side, so none waits
// for one that does not answer.
const (
	// freezeBudget bounds how long games may keep a freeze waiting.
	freezeBudget = 15 * time.Second
	// freezeWait is how long the next core waits for the old one to freeze
	// and send the first bytes: the 30 s above, and what holding the
	// gateway and saving the sessions add. A core that dies meanwhile
	// closes the socket, which ends the wait at once.
	freezeWait = 90 * time.Second
	// handoverTimeout bounds each other step of a handover on the socket.
	handoverTimeout = 30 * time.Second
	// stoppingAnswerWait is how long a core that was told to stop still
	// waits for the old core's answer once it has said it is ready.
	stoppingAnswerWait = 2 * time.Second
)

// maxHandoverBytes caps the encoded handover a core reads.
const maxHandoverBytes = 1 << 30

// Socket names in a handover.
const (
	sockTCP      = "tcp"
	sockWS       = "websocket"
	sockUDP      = "udp"
	sockStore    = "store"
	sockAdmin    = "admin"
	sockHandover = "handover"
)

// sockets are the listening sockets a core serves on, which pass to the
// core that takes over from it.
type sockets struct {
	tcp, ws  net.Listener
	udp      *net.UDPConn
	store    net.Listener      // nil when the store API is not served
	admin    net.Listener      // nil when the admin API is not served
	handover *net.UnixListener // nil without a handover socket
}

// namedSocket is one socket of a core and its name in a handover.
type namedSocket struct {
	name string
	c    io.Closer
}

// list returns the sockets the core has, in handover order.
func (s sockets) list() []namedSocket {
	var out []namedSocket
	add := func(name string, c io.Closer, ok bool) {
		if ok {
			out = append(out, namedSocket{name, c})
		}
	}
	add(sockTCP, s.tcp, s.tcp != nil)
	add(sockWS, s.ws, s.ws != nil)
	add(sockUDP, s.udp, s.udp != nil)
	add(sockStore, s.store, s.store != nil)
	add(sockAdmin, s.admin, s.admin != nil)
	add(sockHandover, s.handover, s.handover != nil)
	return out
}

// close closes every socket.
func (s sockets) close() {
	for _, ns := range s.list() {
		_ = ns.c.Close()
	}
}

// release closes every socket but leaves the files of the Unix ones, for
// the core that serves on them.
func (s sockets) release() {
	s.keepUnixPaths()
	s.close()
}

// keepUnixPaths makes closing the Unix listeners leave their socket files,
// which the next core serves on.
func (s sockets) keepUnixPaths() {
	if l, ok := s.store.(*net.UnixListener); ok {
		l.SetUnlinkOnClose(false)
	}
	if s.handover != nil {
		s.handover.SetUnlinkOnClose(false)
	}
}

// filer is a socket whose descriptor can be duplicated.
type filer interface {
	File() (*os.File, error)
}

// files duplicates each socket's descriptor for the next core and names
// it.
func (s sockets) files() ([]string, []*os.File, error) {
	var names []string
	var files []*os.File
	for _, ns := range s.list() {
		f, ok := ns.c.(filer)
		if !ok {
			closeFiles(files)
			return nil, nil, fmt.Errorf("the %s socket cannot be handed over", ns.name)
		}
		file, err := f.File()
		if err != nil {
			closeFiles(files)
			return nil, nil, fmt.Errorf("the %s socket: %w", ns.name, err)
		}
		names, files = append(names, ns.name), append(files, file)
	}
	return names, files, nil
}

func closeFiles(files []*os.File) {
	for _, f := range files {
		_ = f.Close()
	}
}

// acceptHandovers passes each core that asks to take over, in the format
// this core speaks, to reqs, until ln closes or ctx ends. A core asking in
// another format is refused, and this core carries on.
func acceptHandovers(ctx context.Context, ln *net.UnixListener, reqs chan<- *net.UnixConn, logger *slog.Logger) {
	for {
		c, err := ln.AcceptUnix()
		if err != nil {
			return
		}
		_ = c.SetDeadline(time.Now().Add(handoverTimeout))
		var b [1]byte
		if _, err := io.ReadFull(c, b[:]); err != nil {
			_ = c.Close()
			continue
		}
		if b[0] != handoverFormat {
			logger.Warn("refusing a handover in another format", "format", b[0], "want", handoverFormat)
			_, _ = c.Write([]byte{0})
			_ = c.Close()
			continue
		}
		select {
		case reqs <- c:
		case <-ctx.Done():
			_, _ = c.Write([]byte{0})
			_ = c.Close()
			return
		}
	}
}

// sendHandover sends the sockets in files, named names, and the rest of
// the handover to the core on c, and waits until it has read them.
func sendHandover(c *net.UnixConn, names []string, files []*os.File, sessions []string, h *runtime.Handover) error {
	records := make([][]byte, len(sessions))
	for i, id := range sessions {
		records[i] = []byte(id)
	}
	payload, err := wire.Marshal(map[string]any{
		"sockets":  stringsValue(names),
		"sessions": runtime.PackRecords(records),
		"runtime":  h.Value(),
	})
	if err != nil {
		return err
	}
	_ = c.SetDeadline(time.Now().Add(handoverTimeout))
	fds := make([]int, len(files))
	for i, f := range files {
		if fds[i], err = descriptor(f); err != nil {
			return err
		}
	}
	head := make([]byte, 9)
	head[0] = 1
	binary.BigEndian.PutUint64(head[1:], uint64(len(payload)))
	if _, _, err := c.WriteMsgUnix(head, syscall.UnixRights(fds...), nil); err != nil {
		return err
	}
	if _, err := c.Write(payload); err != nil {
		return err
	}
	// The next core builds itself before it is ready; the wait starts now.
	_ = c.SetDeadline(time.Now().Add(handoverTimeout))
	var ready [1]byte
	if _, err := io.ReadFull(c, ready[:]); err != nil {
		return fmt.Errorf("the next core is not ready: %w", err)
	}
	if ready[0] != 1 {
		return fmt.Errorf("the next core answered %d, not ready", ready[0])
	}
	if _, err := c.Write([]byte{1}); err != nil {
		return fmt.Errorf("telling the next core to serve: %w", err)
	}
	return nil
}

// descriptor returns the descriptor of f, valid while f stays open. Fd would
// also make it block, and with it the socket it was duplicated from.
func descriptor(f *os.File) (fd int, err error) {
	rc, err := f.SyscallConn()
	if err != nil {
		return 0, err
	}
	err = rc.Control(func(p uintptr) { fd = int(p) })
	return fd, err
}

func stringsValue(ss []string) []any {
	out := make([]any, len(ss))
	for i, s := range ss {
		out[i] = s
	}
	return out
}

// inherited is what a core that takes over gets from the old one.
type inherited struct {
	socks    sockets
	sessions []string
	runtime  *runtime.Handover
}

// takeOver asks the core listening on the handover socket at path to hand
// over, and returns what it handed over and the connection, on which
// confirmHandover then completes the handover. On error the connection is
// closed, and the old core serves on.
func takeOver(ctx context.Context, path string) (in *inherited, conn *net.UnixConn, err error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, nil, fmt.Errorf("handover: %w", err)
	}
	c := nc.(*net.UnixConn)
	// A core told to stop while the old one freezes does not wait for it.
	stop := context.AfterFunc(ctx, func() { _ = c.Close() })
	in, err = readHandover(c)
	if !stop() {
		if err == nil {
			in.socks.release()
		}
		err = fmt.Errorf("handover: %w", ctx.Err())
	}
	if err != nil {
		_ = c.Close()
		return nil, nil, err
	}
	return in, c, nil
}

// readHandover reads what the old core on c hands over.
func readHandover(c *net.UnixConn) (*inherited, error) {
	_ = c.SetDeadline(time.Now().Add(freezeWait))
	if _, err := c.Write([]byte{handoverFormat}); err != nil {
		return nil, fmt.Errorf("handover: %w", err)
	}

	// The old core freezes before it answers further.
	head := make([]byte, 9)
	oob := make([]byte, syscall.CmsgSpace(8*4))
	var files []*os.File
	got := 0
	for got < len(head) {
		n, oobn, _, _, err := c.ReadMsgUnix(head[got:], oob)
		if err != nil {
			closeFiles(files)
			if got == 0 && errors.Is(err, io.EOF) {
				return nil, errors.New("handover: the old core closed the socket")
			}
			return nil, fmt.Errorf("handover: %w", err)
		}
		if got == 0 && n > 0 && head[0] == 0 {
			return nil, errors.New("handover: the old core refused")
		}
		if got == 0 {
			_ = c.SetDeadline(time.Now().Add(handoverTimeout))
		}
		got += n
		if oobn > 0 {
			fs, err := parseRights(oob[:oobn])
			files = append(files, fs...)
			if err != nil {
				closeFiles(files)
				return nil, err
			}
		}
	}
	size := binary.BigEndian.Uint64(head[1:])
	if size > maxHandoverBytes {
		closeFiles(files)
		return nil, fmt.Errorf("handover: %d bytes is too large", size)
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(c, payload); err != nil {
		closeFiles(files)
		return nil, fmt.Errorf("handover: %w", err)
	}
	in, err := parseHandover(payload, files)
	closeFiles(files) // the sockets hold descriptors of their own
	return in, err
}

// confirmHandover tells the old core on c that this core is ready to
// serve, and waits for it to answer that it has stopped. Without that
// answer the old core serves on, and this one must not.
//
// A core told to stop does not say it is ready. Told to stop after it has
// said so, it still waits for the answer: the old core may have left it the
// game processes, which it then has to stop.
func confirmHandover(ctx context.Context, c *net.UnixConn) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("handover: %w", err)
	}
	if _, err := c.Write([]byte{1}); err != nil {
		return fmt.Errorf("handover: telling the old core this one is ready: %w", err)
	}
	// The old core answers at once or not at all, and gives up on this
	// core within handoverTimeout; the deadline only guards against a
	// core that hangs.
	_ = c.SetDeadline(time.Now().Add(2 * handoverTimeout))
	stop := context.AfterFunc(ctx, func() { _ = c.SetDeadline(time.Now().Add(stoppingAnswerWait)) })
	defer stop()
	var b [1]byte
	if _, err := io.ReadFull(c, b[:]); err != nil {
		return fmt.Errorf("handover: the old core carried on: %w", err)
	}
	if b[0] != 1 {
		return fmt.Errorf("handover: the old core answered %d", b[0])
	}
	return nil
}

// parseRights returns the descriptors an SCM_RIGHTS message carries.
func parseRights(oob []byte) ([]*os.File, error) {
	msgs, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return nil, fmt.Errorf("handover: %w", err)
	}
	var files []*os.File
	for _, m := range msgs {
		fds, err := syscall.ParseUnixRights(&m)
		if err != nil {
			closeFiles(files)
			return nil, fmt.Errorf("handover: %w", err)
		}
		for _, fd := range fds {
			files = append(files, os.NewFile(uintptr(fd), "handover"))
		}
	}
	return files, nil
}

// parseHandover reads the encoded handover and makes sockets of files.
func parseHandover(payload []byte, files []*os.File) (*inherited, error) {
	v, err := wire.Unmarshal(payload)
	if err != nil {
		return nil, fmt.Errorf("handover: %w", err)
	}
	m, _ := v.(map[string]any)
	names, okN := m["sockets"].([]any)
	sessions, okS := m["sessions"].([]byte)
	if !okN || !okS || len(names) != len(files) {
		return nil, fmt.Errorf("handover: %d sockets for %d descriptors, or no session list", len(names), len(files))
	}
	ids, err := runtime.UnpackRecords(sessions)
	if err != nil {
		return nil, fmt.Errorf("handover: sessions: %w", err)
	}
	in := &inherited{}
	for _, id := range ids {
		in.sessions = append(in.sessions, string(id))
	}
	if in.runtime, err = runtime.HandoverFromValue(m["runtime"]); err != nil {
		return nil, err
	}
	sockNames := make([]string, len(names))
	for i, nv := range names {
		sockNames[i], _ = nv.(string)
	}
	if in.socks, err = socketsFrom(sockNames, files); err != nil {
		return nil, err
	}
	return in, nil
}

// socketsFrom makes the sockets named names of files, which keep
// descriptors of their own.
func socketsFrom(names []string, files []*os.File) (sockets, error) {
	var s sockets
	for i, name := range names {
		if err := s.set(name, files[i]); err != nil {
			s.release()
			return sockets{}, err
		}
	}
	if s.tcp == nil || s.ws == nil || s.udp == nil {
		s.release()
		return sockets{}, errors.New("handover: a client socket is missing")
	}
	return s, nil
}

// set makes the socket named name from f.
func (s *sockets) set(name string, f *os.File) error {
	if name == sockUDP {
		pc, err := net.FilePacketConn(f)
		if err != nil {
			return fmt.Errorf("handover: the %s socket: %w", name, err)
		}
		udp, ok := pc.(*net.UDPConn)
		if !ok {
			_ = pc.Close()
			return fmt.Errorf("handover: the %s socket is not UDP", name)
		}
		s.udp = udp
		return nil
	}
	ln, err := net.FileListener(f)
	if err != nil {
		return fmt.Errorf("handover: the %s socket: %w", name, err)
	}
	if ul, ok := ln.(*net.UnixListener); ok {
		// A clean stop removes the socket file, as for a socket this
		// core opened itself.
		ul.SetUnlinkOnClose(true)
	}
	switch name {
	case sockTCP:
		s.tcp = ln
	case sockWS:
		s.ws = ln
	case sockStore:
		s.store = ln
	case sockAdmin:
		s.admin = ln
	case sockHandover:
		ul, ok := ln.(*net.UnixListener)
		if !ok {
			_ = ln.Close()
			return errors.New("handover: the handover socket is not a Unix socket")
		}
		s.handover = ul
	default:
		_ = ln.Close()
		return fmt.Errorf("handover: unknown socket %q", name)
	}
	return nil
}
