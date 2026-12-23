package netaccept

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// fakeListener answers Accept with the errors in errs, then with
// connections from conns, until closed.
type fakeListener struct {
	errs    []error
	conns   chan net.Conn
	closed  chan struct{}
	accepts int
}

func newFakeListener(errs ...error) *fakeListener {
	return &fakeListener{errs: errs, conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (l *fakeListener) Accept() (net.Conn, error) {
	l.accepts++
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: err}
	}
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, &net.OpError{Op: "accept", Net: "tcp", Err: net.ErrClosed}
	}
}

func (l *fakeListener) Close() error   { close(l.closed); return nil }
func (l *fakeListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1} }

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// TestAcceptLoopRetries runs out of file descriptors twice. The loop waits
// 5 ms and then 10 ms, warns once and serves the next connection.
func TestAcceptLoopRetries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := newFakeListener(syscall.EMFILE, syscall.EMFILE)
		done := make(chan struct{})
		got := make(chan net.Conn)
		result := make(chan error, 1)
		var logged bytes.Buffer
		start := time.Now()
		go func() {
			result <- Loop(done, ln, slog.New(slog.NewTextHandler(&logged, nil)), func(c net.Conn) { got <- c })
		}()

		client, server := net.Pipe()
		defer func() { _ = client.Close() }()
		defer func() { _ = server.Close() }()
		ln.conns <- server
		if waited := time.Since(start); waited != 15*time.Millisecond {
			t.Errorf("waited %v over two failures, want 15ms", waited)
		}
		if c := <-got; c != server {
			t.Fatalf("handled %v, want the accepted connection", c)
		}
		close(done)
		_ = ln.Close()
		if err := <-result; err != nil {
			t.Fatalf("Loop returned %v after done closed", err)
		}
		if n := strings.Count(logged.String(), "level=WARN"); n != 1 {
			t.Fatalf("%d warnings, want 1:\n%s", n, logged.String())
		}
	})
}

// TestWaitIsBounded fails every accept for a minute: the wait grows no
// longer than a second, and the log gets a line every 10 seconds at most.
func TestWaitIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errs := make([]error, 1000)
		for i := range errs {
			errs[i] = syscall.ENFILE
		}
		ln := newFakeListener(errs...)
		done := make(chan struct{})
		result := make(chan error, 1)
		var logged bytes.Buffer
		go func() {
			result <- Loop(done, ln, slog.New(slog.NewTextHandler(&logged, nil)), func(net.Conn) {})
		}()
		time.Sleep(time.Minute)
		close(done)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		if ln.accepts < 60 || ln.accepts > 75 {
			t.Errorf("%d accepts in a minute, want about one a second", ln.accepts)
		}
		if n := strings.Count(logged.String(), "level=WARN"); n < 5 || n > 7 {
			t.Errorf("%d warnings in a minute, want about 6", n)
		}
	})
}

// TestStopDuringWait stops the loop while it waits to try again; it must
// not sit out the wait.
func TestStopDuringWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ln := newFakeListener(syscall.EMFILE)
		done := make(chan struct{})
		result := make(chan error, 1)
		start := time.Now()
		go func() { result <- Loop(done, ln, discard(), func(net.Conn) {}) }()
		synctest.Wait() // the loop is in its first wait
		close(done)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited != 0 {
			t.Fatalf("stopping took %v", waited)
		}
	})
}

// TestClosedListenerFails closes the listener while the loop should run.
func TestClosedListenerFails(t *testing.T) {
	ln := newFakeListener()
	_ = ln.Close()
	if err := Loop(make(chan struct{}), ln, discard(), func(net.Conn) {}); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Loop returned %v, want net.ErrClosed", err)
	}
}
