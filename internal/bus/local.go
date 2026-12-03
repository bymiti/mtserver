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
	// The read lock is held through the send, so Close can close the channel
	// only once no publisher is sending on it.
	b.mu.RLock()
	defer b.mu.RUnlock()
	s, ok := b.subs[e.To]
	if !ok {
		return fmt.Errorf("%w: %s", ErrNoRoute, e.To)
	}
	select {
	case s.ch <- e:
		return nil
	case <-s.closed:
		return fmt.Errorf("%w: %s", ErrClosed, e.To)
	case <-ctx.Done():
		return ctx.Err()
	}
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
}

func (s *localSub) Address() Address   { return s.addr }
func (s *localSub) C() <-chan Envelope { return s.ch }

func (s *localSub) Close() {
	s.once.Do(func() {
		// Wake publishers blocked on a full buffer first, so they release the
		// read lock that the write lock below waits for.
		close(s.closed)
		s.bus.mu.Lock()
		delete(s.bus.subs, s.addr)
		close(s.ch)
		s.bus.mu.Unlock()
	})
}
