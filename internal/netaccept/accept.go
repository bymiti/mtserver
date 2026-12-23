// Package netaccept runs accept loops that outlive the errors a busy
// machine makes, such as running out of file descriptors.
package netaccept

import (
	"errors"
	"log/slog"
	"net"
	"time"
)

const (
	// minWait and maxWait bound the wait after a failed accept, which
	// doubles from one failure to the next.
	minWait = 5 * time.Millisecond
	maxWait = time.Second
	// warnEvery is the shortest gap between two warnings of one loop.
	warnEvery = 10 * time.Second
)

// Loop accepts connections on ln and passes each to handle, until done is
// closed or ln is. It accepts no other connection while handle runs, so
// handle returns at once unless connections are to be served one at a time.
// The caller closes done first and ln after it to stop the loop, which then
// returns nil. When ln closes while done is open, Loop returns the error,
// which wraps net.ErrClosed. After any other error it waits, from 5 ms up to
// a second as errors follow each other, and tries again: connections that
// end free what the next accept needs. It logs such errors to log, at most
// once every 10 seconds.
func Loop(done <-chan struct{}, ln net.Listener, log *slog.Logger, handle func(net.Conn)) error {
	var (
		wait     time.Duration
		lastWarn time.Time
	)
	for {
		c, err := ln.Accept()
		if err == nil {
			wait = 0
			handle(c)
			continue
		}
		select {
		case <-done:
			return nil
		default:
		}
		if errors.Is(err, net.ErrClosed) {
			return err
		}
		if now := time.Now(); lastWarn.IsZero() || now.Sub(lastWarn) >= warnEvery {
			lastWarn = now
			log.Warn("accepting connections fails; trying again", "addr", ln.Addr(), "err", err)
		}
		wait = min(max(2*wait, minWait), maxWait)
		t := time.NewTimer(wait)
		select {
		case <-done:
			t.Stop()
			return nil
		case <-t.C:
		}
	}
}
