package sdk

import (
	"context"
	"sync"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
)

// lostJob closes a room whose connection to the server is lost.
type lostJob struct{}

// jobQueue is an unbounded FIFO of room jobs, so the connection reader
// never waits on a room, which may itself wait on the reader for the
// answer to a host call.
type jobQueue struct {
	mu     sync.Mutex
	items  []any
	closed bool
	signal chan struct{} // holds a token while items is not empty
}

// push queues job and reports false once the queue is closed.
func (q *jobQueue) push(job any) bool {
	q.mu.Lock()
	if q.closed {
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

func (q *jobQueue) take() []any {
	q.mu.Lock()
	defer q.mu.Unlock()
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

// roomWorker runs one room's handler, one event at a time.
type roomWorker struct {
	s       *session
	room    *Room
	cancel  context.CancelFunc
	jobs    *jobQueue
	handler RoomHandler
}

func (s *session) newWorker(id uint64) *roomWorker {
	ctx, cancel := context.WithCancel(context.Background())
	w := &roomWorker{
		s:      s,
		room:   &Room{id: id, host: s, store: s.store, ctx: ctx},
		cancel: cancel,
		jobs:   &jobQueue{signal: make(chan struct{}, 1)},
	}
	s.wg.Go(w.run)
	return w
}

func (w *roomWorker) run() {
	for range w.jobs.signal {
		for _, job := range w.jobs.take() {
			if w.handle(job) {
				w.finish()
				return
			}
		}
	}
}

// finish removes the room and answers the requests still queued for it.
func (w *roomWorker) finish() {
	w.cancel()
	w.s.removeRoom(w)
	for _, job := range w.jobs.close() {
		if m, ok := job.(protocol.Message); ok {
			w.s.reply(m, nil, &Error{Code: CodeNotFound, Message: "no such room"})
		}
	}
}

// handle runs one job and reports whether the room has closed.
func (w *roomWorker) handle(job any) bool {
	m, ok := job.(protocol.Message)
	if !ok { // lostJob
		if w.handler != nil {
			w.handler.Closing(contract.ReasonGameLost)
		}
		return true
	}
	a := contract.ReadArgs(m.Body)
	if m.Name == contract.RoomCreated {
		if w.handler != nil {
			w.s.reply(m, nil, &Error{Code: CodeBadRequest, Message: "the room exists"})
			return false
		}
		h, err := w.s.game.NewRoom(w.room, a.Any("options"))
		if err == nil && h == nil {
			err = &Error{Code: CodeInternal, Message: "no room handler"}
		}
		w.s.reply(m, nil, err)
		w.handler = h
		return err != nil
	}
	if w.handler == nil {
		w.s.reply(m, nil, &Error{Code: CodeNotFound, Message: "no such room"})
		return false
	}
	switch m.Name {
	case contract.PlayerJoined:
		player := a.Str("player")
		if a.Err != nil {
			w.s.reply(m, nil, &Error{Code: CodeBadRequest, Message: a.Err.Error()})
			return false
		}
		body, err := w.handler.Join(player)
		w.s.reply(m, body, err)
	case contract.PlayerLeft:
		if player := a.Str("player"); a.Err == nil {
			w.handler.Leave(player)
		}
	case contract.PlayerMessage:
		player, name, body := a.Str("player"), a.Str("name"), a.Any("body")
		if a.Err != nil {
			w.s.reply(m, nil, &Error{Code: CodeBadRequest, Message: a.Err.Error()})
			return false
		}
		out, err := w.handler.Message(player, name, body)
		w.s.reply(m, out, err)
	case contract.Tick:
		if th, ok := w.handler.(TickHandler); ok {
			n := a.Uint("tick")
			msgs := tickMessages(a.Any("messages"))
			if a.Err == nil {
				th.Tick(n, msgs)
			}
		}
	case contract.Timer:
		if th, ok := w.handler.(TimerHandler); ok {
			id, name := a.Uint("timer"), a.Str("name")
			if a.Err == nil {
				th.Timer(id, name)
			}
		}
	case contract.RoomClosing:
		reason, _ := a.OptStr("reason")
		w.handler.Closing(reason)
		w.s.reply(m, nil, nil)
		return true
	default:
		w.s.reply(m, nil, &Error{Code: CodeNotFound, Message: "unknown event " + m.Name})
	}
	return false
}

// tickMessages reads the batched player messages of a tick.
func tickMessages(v any) []PlayerMessage {
	arr, _ := v.([]any)
	out := make([]PlayerMessage, 0, len(arr))
	for _, x := range arr {
		a := contract.ReadArgs(x)
		pm := PlayerMessage{Player: a.Str("player"), Name: a.Str("name"), Body: a.Any("body")}
		if a.Err == nil {
			out = append(out, pm)
		}
	}
	return out
}
