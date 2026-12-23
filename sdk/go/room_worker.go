//go:build !wasip1

package sdk

import (
	"context"
	"sync"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
)

// lostJob closes a room whose connection to the server is lost.
type lostJob struct{}

// maxWaitingJobs bounds a room's queue for the one-way player messages
// that clients send at their own pace. Past it, such a message is
// dropped. Every other job is queued: the server bounds those itself, as
// it waits for the answer to each request and sends core events at its
// own pace.
const maxWaitingJobs = 1024

// jobQueue is a FIFO of room jobs that never blocks, so the connection
// reader never waits on a room, which may itself wait on the reader for
// the answer to a host call.
type jobQueue struct {
	mu     sync.Mutex
	items  []any
	closed bool
	// dropping is set while the queue refuses jobs for being full, until
	// the room takes what waits.
	dropping bool
	warned   bool          // the drops since then have been reported
	signal   chan struct{} // holds a token while items is not empty
}

// push queues job and reports false once the queue is closed.
func (q *jobQueue) push(job any) bool { return q.pushBelow(job, -1) }

// pushBelow is push for a job that is also refused while limit jobs
// wait; a negative limit means none.
func (q *jobQueue) pushBelow(job any, limit int) bool {
	q.mu.Lock()
	if q.closed || (limit >= 0 && len(q.items) >= limit) {
		q.dropping = q.dropping || !q.closed
		q.mu.Unlock()
		return false
	}
	q.items = append(q.items, job)
	q.mu.Unlock()
	select {
	case q.signal <- struct{}{}:
	default:
	}
	return true
}

// startDropping reports whether the queue has been refusing jobs for being
// full, and is told so for the first time since the room last took what
// waited.
func (q *jobQueue) startDropping() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	first := q.dropping && !q.warned
	q.warned = q.warned || q.dropping
	return first
}

func (q *jobQueue) take() []any {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.dropping, q.warned = false, false
	items := q.items
	q.items = nil
	return items
}

// close stops the queue and returns the jobs it still held.
func (q *jobQueue) close() []any {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	items := q.items
	q.items = nil
	return items
}

// roomWorker runs one room's handler on its own goroutine, one event at a
// time.
type roomWorker struct {
	h      *gameHost
	room   *Room
	cancel context.CancelFunc
	jobs   *jobQueue
	ev     roomEvents
}

func (h *gameHost) newWorker(id uint64) *roomWorker {
	ctx, cancel := context.WithCancel(context.Background())
	room := &Room{id: id, host: h, store: h.store, ctx: ctx}
	w := &roomWorker{
		h:      h,
		room:   room,
		cancel: cancel,
		jobs:   &jobQueue{signal: make(chan struct{}, 1)},
		ev:     roomEvents{game: h.game, room: room, reply: h.reply},
	}
	h.wg.Go(w.run)
	return w
}

func (w *roomWorker) run() {
	for range w.jobs.signal {
		jobs := w.jobs.take()
		for i, job := range jobs {
			if w.handle(job) {
				w.finish(jobs[i+1:])
				return
			}
		}
	}
}

// finish removes the room and answers the requests it no longer handles:
// those in rest, which run had already taken, and those still queued.
func (w *roomWorker) finish(rest []any) {
	w.cancel()
	w.h.removeRoom(w)
	for _, job := range append(rest, w.jobs.close()...) {
		if m, ok := job.(protocol.Message); ok {
			w.h.reply(m, nil, &Error{Code: CodeNotFound, Message: "no such room"})
		}
	}
}

// handle runs one job and reports whether the room has closed.
func (w *roomWorker) handle(job any) bool {
	m, ok := job.(protocol.Message)
	if !ok { // lostJob
		w.ev.lost()
		return true
	}
	return w.ev.handle(m)
}

// lost tells the handler that the room is gone with its connection.
func (re *roomEvents) lost() {
	if re.handler != nil {
		re.handler.Closing(contract.ReasonGameLost)
	}
}
