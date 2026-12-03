// Package load drives the arena example with many simulated players and
// reports how well a server keeps the arena's tick rate. Each player
// connects over TCP, binds UDP, joins a room and then, for the measured
// time, steers over UDP and reads the room's state from UDP while it
// pings over TCP. The rooms report their own tick statistics, and the
// processes named in Config.PIDs their CPU time.
package load

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/goforgames/gopherserver/internal/protocol"
	"github.com/goforgames/gopherserver/internal/testclient"
)

// Config sets up a load run.
type Config struct {
	Addr      string        // the server's TCP address, host:port; datagrams go to the same host
	Game      uint64        // the arena game's ID
	Players   int           // simulated players
	RoomSize  int           // players per room; the last room takes the rest
	Duration  time.Duration // how long to measure
	InputRate float64       // moves each player sends per second
	// PIDs lists processes whose CPU time the report counts, such as the
	// core and the game process. It is read from /proc, so only on Linux.
	PIDs []int
}

// pingEvery is how often a player pings over TCP, which acknowledges what
// the server sent it there.
const pingEvery = 2 * time.Second

// player is one simulated player.
type player struct {
	c    *testclient.Client
	u    *testclient.UDP
	room uint64

	moves  uint64
	errors uint64   // error messages the server sent over TCP
	udp    stateLog // states that came in datagrams
	tcp    stateLog // states that came over the connection, too large for a datagram
}

// stateLog records the state messages one path delivered to a player.
type stateLog struct {
	states  uint64
	minTick uint64
	maxTick uint64
	last    time.Time
	gaps    []time.Duration // between consecutive states
}

func (l *stateLog) add(m protocol.Message) {
	body, _ := m.Body.(map[string]any)
	tick, ok := body["tick"].(uint64)
	if m.Name != "state" || !ok {
		return
	}
	now := time.Now()
	if !l.last.IsZero() {
		l.gaps = append(l.gaps, now.Sub(l.last))
	}
	l.last = now
	l.states++
	if l.minTick == 0 || tick < l.minTick {
		l.minTick = tick
	}
	l.maxTick = max(l.maxTick, tick)
}

// Run runs a load test and returns its report.
func Run(ctx context.Context, cfg Config) (Report, error) {
	if cfg.Players < 1 || cfg.RoomSize < 1 || cfg.Duration <= 0 || cfg.InputRate <= 0 {
		return Report{}, errors.New("load: Players, RoomSize, Duration and InputRate must be positive")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil {
		return Report{}, err
	}
	players, err := connect(ctx, cfg, host)
	defer func() {
		for _, p := range players {
			bye(p)
		}
	}()
	if err != nil {
		return Report{}, err
	}
	rooms, err := seat(ctx, cfg, players)
	if err != nil {
		return Report{}, err
	}
	// Setup ticks do not count.
	for _, creator := range rooms {
		if _, err := creator.c.Do(ctx, testclient.Room(creator.room), "stats", map[string]any{"reset": true}); err != nil {
			return Report{}, fmt.Errorf("load: resetting room %d stats: %w", creator.room, err)
		}
	}

	cpuBefore, err := cpuTime(cfg.PIDs)
	if err != nil {
		return Report{}, err
	}
	start := time.Now()
	if err := drive(ctx, cfg, players); err != nil {
		return Report{}, err
	}
	elapsed := time.Since(start)
	cpuAfter, err := cpuTime(cfg.PIDs)
	if err != nil {
		return Report{}, err
	}

	var stats []map[string]any
	for _, creator := range rooms {
		body, err := creator.c.Do(ctx, testclient.Room(creator.room), "stats", nil)
		if err != nil {
			return Report{}, fmt.Errorf("load: room %d stats: %w", creator.room, err)
		}
		m, ok := body.(map[string]any)
		if !ok {
			return Report{}, fmt.Errorf("load: room %d stats: %T", creator.room, body)
		}
		stats = append(stats, m)
	}
	for i := range cpuAfter {
		cpuAfter[i] -= cpuBefore[i]
	}
	return newReport(cfg, players, len(rooms), elapsed, stats, cpuAfter), nil
}

// connect opens every player's session and binds and pings its UDP.
func connect(ctx context.Context, cfg Config, host string) ([]*player, error) {
	players := make([]*player, 0, cfg.Players)
	for range cfg.Players {
		c, err := testclient.Connect(ctx, testclient.TCP(cfg.Addr))
		if err != nil {
			return players, fmt.Errorf("load: connect: %w", err)
		}
		p := &player{c: c}
		players = append(players, p)
		if p.u, err = c.BindUDP(ctx, host); err != nil {
			return players, fmt.Errorf("load: bind udp: %w", err)
		}
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err = p.u.Ping(pingCtx)
		cancel()
		if err != nil {
			return players, fmt.Errorf("load: udp ping: %w", err)
		}
	}
	return players, nil
}

// seat puts the players in rooms of cfg.RoomSize and returns each room's
// creator.
func seat(ctx context.Context, cfg Config, players []*player) ([]*player, error) {
	var creators []*player
	for i, p := range players {
		if i%cfg.RoomSize == 0 {
			id, _, err := p.c.CreateRoom(ctx, cfg.Game, nil, nil)
			if err != nil {
				return nil, fmt.Errorf("load: create room: %w", err)
			}
			p.room = id
			creators = append(creators, p)
			continue
		}
		p.room = creators[len(creators)-1].room
		if _, err := p.c.JoinRoom(ctx, p.room, ""); err != nil {
			return nil, fmt.Errorf("load: join room %d: %w", p.room, err)
		}
	}
	return creators, nil
}

// drive runs every player for cfg.Duration.
func drive(ctx context.Context, cfg Config, players []*player) error {
	// The run ends by cancel, not by a deadline: a deadline also becomes
	// the sockets' own, which can fire before ctx reports it has ended,
	// and the end of the run would look like a failure.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := time.AfterFunc(cfg.Duration, cancel)
	defer stop.Stop()
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		mu.Unlock()
	}
	for _, p := range players {
		wg.Go(func() { fail(p.converse(ctx)) })
		wg.Go(func() { fail(p.steer(ctx, cfg.InputRate)) })
		wg.Go(func() { fail(p.watch(ctx)) })
	}
	wg.Wait()
	return firstErr
}

// converse reads the connection while it pings every pingEvery, until
// ctx ends. The reader is never cut off mid-frame, so the connection stays
// usable: once ctx ends, a last ping goes out and the reader stops at its
// pong, or the connection is dropped if no pong comes in time.
func (p *player) converse(ctx context.Context) error {
	var stopping atomic.Bool
	done := make(chan error, 1)    // the reader's outcome
	stopped := make(chan struct{}) // closed once the reader has returned
	go func() {
		defer close(stopped)
		for {
			m, err := p.c.Next(context.Background())
			if err != nil {
				done <- fmt.Errorf("load: reading the connection: %w", err)
				return
			}
			switch m.Kind {
			case protocol.KindError:
				p.errors++
			case protocol.KindPong:
				if stopping.Load() {
					done <- nil
					return
				}
			case protocol.KindMessage:
				p.tcp.add(m)
			}
		}
	}()
	// A ping runs to the end even when ctx ends, so no frame is cut short.
	ping := func() error {
		pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return p.c.Ping(pingCtx)
	}
	// abandon drops the connection and waits for the reader to stop.
	abandon := func(err error) error {
		_ = p.c.Drop()
		<-stopped
		return err
	}
	t := time.NewTicker(pingEvery)
	defer t.Stop()
	for {
		select {
		case err := <-done:
			return err
		case <-t.C:
			if err := ping(); err != nil {
				return abandon(fmt.Errorf("load: ping: %w", err))
			}
			continue
		case <-ctx.Done():
		}
		stopping.Store(true)
		if err := ping(); err != nil {
			return abandon(fmt.Errorf("load: ping: %w", err))
		}
		select {
		case err := <-done:
			return err
		case <-time.After(5 * time.Second):
			return abandon(errors.New("load: the connection did not answer the last ping"))
		}
	}
}

// steer sends moves at rate per second, changing direction now and then,
// from a random point in the first period so players spread their sends.
func (p *player) steer(ctx context.Context, rate float64) error {
	period := time.Duration(float64(time.Second) / rate)
	select {
	case <-ctx.Done():
		return nil
	case <-time.After(rand.N(period)):
	}
	t := time.NewTicker(period)
	defer t.Stop()
	var x, y float64
	for {
		if rand.IntN(int(rate)+1) == 0 { // about once a second
			x, y = rand.Float64()*2-1, rand.Float64()*2-1
		}
		if err := p.u.Send(testclient.Room(p.room), "move", map[string]any{"x": x, "y": y}); err != nil {
			return fmt.Errorf("load: send move: %w", err)
		}
		p.moves++
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// watch reads datagrams until ctx ends.
func (p *player) watch(ctx context.Context) error {
	for {
		m, err := p.u.Receive(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("load: udp receive: %w", err)
		}
		p.udp.add(m)
	}
}

// bye ends a player's session and closes its sockets.
func bye(p *player) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = p.c.Bye(ctx)
	if p.u != nil {
		_ = p.u.Close()
	}
}
