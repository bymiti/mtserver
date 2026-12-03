package bus

import (
	"context"
	"fmt"
	"sync"
)

// Local is the in-process Bus. The zero value is not usable; call NewLocal.
type Local struct {
	mu   sync.RWMutex
	subs map[Address]*localSub
}

// NewLocal returns an empty in-process bus.
func NewLocal() *Local {
	return &Local{subs: make(map[Address]*localSub)}
}

// Publish implements Bus.
func (b *Local) Publish(ctx context.Context, e Envelope) error {
	b.mu.RLock()
	s, ok := b.subs[e.To]
	b.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s", ErrNoRoute, e.To)
	}
	return s.deliver(ctx, e)
}

// Subscribe implements Bus.
func (b *Local) Subscribe(addr Address, buffer int) (Subscription, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.subs[addr]; ok {
		return nil, fmt.Errorf("%w: %s", ErrAddressInUse, addr)
	}
	s := &localSub{bus: b, addr: addr, ch: make(chan Envelope, max(buffer, 0)), closed: make(chan struct{})}
	b.subs[addr] = s
	return s, nil
}

type localSub struct {
	bus    *Local
	addr   Address
	ch     chan Envelope
	closed chan struct{}
	once   sync.Once

	// sendMu is held for reading by each send and for writing while the
	// channel closes, so no send runs on a closed channel. Only this
	// subscription's publishers wait on it, never the whole bus.
	sendMu sync.RWMutex
	done   bool
}

func (s *localSub) Address() Address   { return s.addr }
func (s *localSub) C() <-chan Envelope { return s.ch }

func (s *localSub) deliver(ctx context.Context, e Envelope) error {
	s.sendMu.RLock()
	defer s.sendMu.RUnlock()
	if s.done {
		return fmt.Errorf("%w: %s", ErrClosed, s.addr)
	}
	if e.Unreliable {
		select {
		case s.ch <- e:
			return nil
		default:
			return fmt.Errorf("%w: %s", ErrDropped, s.addr)
		}
	}
	select {
	case s.ch <- e:
		return nil
	case <-s.closed:
		return fmt.Errorf("%w: %s", ErrClosed, s.addr)
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *localSub) Close() {
	s.once.Do(func() {
		s.bus.mu.Lock()
		delete(s.bus.subs, s.addr)
		s.bus.mu.Unlock()
		// Wake senders blocked on a full buffer first, so they release the
		// read lock that the write lock below waits for.
		close(s.closed)
		s.sendMu.Lock()
		s.done = true
		close(s.ch)
		s.sendMu.Unlock()
	})
}
