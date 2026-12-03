package runtime

import (
	"context"
	"errors"
	"net"
	"syscall"
	"time"
)

// socketOwner returns the ID of the process listening on the Unix socket
// at path, from the credentials the kernel records for the connection.
// It fails when nothing answers there.
func socketOwner(ctx context.Context, path string) (int, error) {
	d := net.Dialer{Timeout: time.Second}
	c, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return 0, err
	}
	defer func() { _ = c.Close() }()
	raw, err := c.(*net.UnixConn).SyscallConn()
	if err != nil {
		return 0, err
	}
	var cred *syscall.Ucred
	var credErr error
	if err := raw.Control(func(fd uintptr) {
		cred, credErr = syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED)
	}); err != nil {
		return 0, err
	}
	if credErr != nil {
		return 0, credErr
	}
	if cred.Pid <= 0 {
		return 0, errors.New("no process ID for the socket's owner")
	}
	return int(cred.Pid), nil
}
