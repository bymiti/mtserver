//go:build !wasip1

package sdk

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/bymiti/mtserver/internal/unixsock"
)

// starvedListener fails its first accepts as a process out of file
// descriptors does.
type starvedListener struct {
	net.Listener
	failures int
}

func (l *starvedListener) Accept() (net.Conn, error) {
	if l.failures > 0 {
		l.failures--
		return nil, &net.OpError{Op: "accept", Net: "unix", Err: syscall.EMFILE}
	}
	return l.Listener.Accept()
}

// TestServeRetriesAccept runs a game process out of file descriptors as the
// server connects: the game keeps running and takes the connection later.
func TestServeRetriesAccept(t *testing.T) {
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "g.sock")
	ln, err := unixsock.Listen(t.Context(), sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	srv := &Server{Game: &brittleGame{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	go func() { served <- srv.Serve(ctx, &starvedListener{Listener: ln, failures: 3}) }()
	dialCore(t, sock) // asks the game to describe itself
	cancel()
	if err := <-served; err != nil {
		t.Fatalf("Serve: %v", err)
	}
}
