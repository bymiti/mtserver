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

	"github.com/goforgames/gopherserver/internal/runtime"
	"github.com/goforgames/gopherserver/pkg/wire"
)

// A core update hands everything over on the handover socket. The new core
// connects and sends one byte, the handover format it reads. The old core
// answers one byte: 0 refuses, and it carries on serving; 1 accepts, and it
// stops taking client messages, freezes its rooms and saves its sessions.
// It then sends an 8-byte big-endian length with its listening sockets
// attached as SCM_RIGHTS, and that many bytes of the binary encoding: a
// map with sockets (their names, in the order attached), sessions (the IDs
// it saved) and runtime (runtime.Handover.Value). The new core answers one
// byte once it has read everything, and the old core exits.
const handoverFormat byte = 1

// handoverTimeout bounds each step of a handover on the socket.
const handoverTimeout = 30 * time.Second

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
	payload, err := wire.Marshal(map[string]any{
		"sockets":  stringsValue(names),
		"sessions": stringsValue(sessions),
		"runtime":  h.Value(),
	})
	if err != nil {
		return err
	}
	_ = c.SetDeadline(time.Now().Add(handoverTimeout))
	fds := make([]int, len(files))
	for i, f := range files {
		fds[i] = int(f.Fd())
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
	var ack [1]byte
	if _, err := io.ReadFull(c, ack[:]); err != nil {
		return fmt.Errorf("the next core did not confirm: %w", err)
	}
	return nil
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
// over, and returns what it handed over once it has confirmed.
func takeOver(ctx context.Context, path string) (*inherited, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("handover: %w", err)
	}
	c := nc.(*net.UnixConn)
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(handoverTimeout))
	if _, err := c.Write([]byte{handoverFormat}); err != nil {
		return nil, fmt.Errorf("handover: %w", err)
	}

	// The old core freezes before it answers further, which may take a
	// while; the deadline covers it.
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
	if err != nil {
		return nil, err
	}
	if _, err := c.Write([]byte{1}); err != nil {
		in.socks.close()
		return nil, fmt.Errorf("handover: %w", err)
	}
	return in, nil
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
	sessions, okS := m["sessions"].([]any)
	if !okN || !okS || len(names) != len(files) {
		return nil, fmt.Errorf("handover: %d sockets for %d descriptors, or no session list", len(names), len(files))
	}
	in := &inherited{}
	for _, s := range sessions {
		id, ok := s.(string)
		if !ok {
			return nil, errors.New("handover: a session ID is not a string")
		}
		in.sessions = append(in.sessions, id)
	}
	if in.runtime, err = runtime.HandoverFromValue(m["runtime"]); err != nil {
		return nil, err
	}
	for i, nv := range names {
		name, _ := nv.(string)
		if err := in.socks.set(name, files[i]); err != nil {
			in.socks.close()
			return nil, err
		}
	}
	if in.socks.tcp == nil || in.socks.ws == nil || in.socks.udp == nil {
		in.socks.close()
		return nil, errors.New("handover: a client socket is missing")
	}
	return in, nil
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
