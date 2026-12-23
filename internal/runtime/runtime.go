package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/tetratelabs/wazero"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/registry"
	"github.com/bymiti/mtserver/internal/router"
)

// Defaults for Config fields left at zero.
const (
	DefaultCallTimeout     = 10 * time.Second
	DefaultWriteTimeout    = 5 * time.Second
	DefaultStartTimeout    = 10 * time.Second
	DefaultRestartDelay    = 200 * time.Millisecond
	DefaultMaxRestartDelay = 30 * time.Second
	DefaultStopTimeout     = 5 * time.Second
	DefaultRoomBuffer      = 256

	DefaultMaxRooms           = 10_000
	DefaultMaxWASMRooms       = 256
	DefaultMaxRoomsPerSession = 8
	DefaultWASMMemoryMB       = 64
)

// Bounds of Config.WASMMemoryMB. WebAssembly cannot address more than the
// upper one.
const (
	MinWASMMemoryMB = 1
	MaxWASMMemoryMB = 4096
)

// stableAfter is how long a game connection must last for the restart
// delay to start again from RestartDelay.
const stableAfter = 10 * time.Second

// deliverTimeout bounds one delivery to a client session.
const deliverTimeout = 5 * time.Second

// Spec says how to run one game: as a game process reached on Socket, or
// as the WASM module at WASM.
type Spec struct {
	// ID is the game's ID, which clients address it by. Required, ≥ 1.
	ID uint64
	// Name is the name the game must declare. Required.
	Name string
	// Socket is the path of a game process's Unix socket. Either Socket or
	// WASM is required.
	Socket string
	// Command, when set, is the program the runtime starts, with Args and
	// Env added to the core's environment, to listen on Socket. When empty,
	// the runtime attaches to a game process that is already listening.
	Command string
	Args    []string
	// Env is added to a started process's environment; for a WASM game it
	// is each instance's environment. Both also get the game's name in
	// MTSERVER_GAME_NAME.
	Env []string
	// WASM is the path of the game's WASM module, a WASI reactor that the
	// runtime runs one instance of per room.
	WASM string
}

// spawned reports whether the runtime starts the game's process itself.
func (s Spec) spawned() bool { return s.Command != "" }

// isWASM reports whether the game runs as a WASM module.
func (s Spec) isWASM() bool { return s.WASM != "" }

// StoreAPI answers store API requests in process. WASM games reach the
// store through it, as they cannot reach the store socket.
type StoreAPI interface {
	// Call answers one request and returns the reply body, or a
	// protocol.ErrorBody as the error.
	Call(ctx context.Context, name string, body any) (any, error)
}

// Config configures a Runtime.
type Config struct {
	// Bus carries messages between sessions, games and rooms. Required.
	Bus bus.Bus
	// Registry keeps track of rooms. Required.
	Registry *registry.Registry
	// Logger receives game events; nil means slog.Default.
	Logger *slog.Logger
	// StoreSocket is the store API socket path handed to spawned games.
	StoreSocket string
	// Store answers the store calls of WASM games; nil means they get
	// an internal error.
	Store StoreAPI
	// WASMCache, when set, keeps the machine code of compiled WASM
	// modules, so a module compiled before, by this or another runtime
	// sharing the cache, is not compiled again. The caller closes it.
	WASMCache wazero.CompilationCache
	// SessionLive, when set, reports whether a client session is still
	// live. A player joins a room only while its session is, so a session
	// that ends while its join waits does not stay in the room. It must
	// report a session as ended before SessionEnded is called for it.
	SessionLive func(session string) bool
	// Sessions, when set, lists the live client sessions, which an admin
	// broadcast reaches.
	Sessions func() []string
	// AdminToken, when set, is the token a client logs in as an admin
	// with, at least MinAdminTokenLen bytes long. Empty means no client
	// can.
	AdminToken string

	// CallTimeout bounds the wait for a game's answer to an event. A WASM
	// instance still handling an event then is stopped, and its room is
	// lost.
	CallTimeout time.Duration
	// WriteTimeout bounds each write to a game socket.
	WriteTimeout time.Duration
	// StartTimeout bounds how long a started process has to answer on its
	// socket, and how long a WASM instance has to start.
	StartTimeout time.Duration
	// RestartDelay is the first wait before a lost game is started or
	// reached again. It doubles after each quick failure, up to
	// MaxRestartDelay.
	RestartDelay    time.Duration
	MaxRestartDelay time.Duration
	// StopTimeout is how long a stopping process has after SIGTERM before
	// it is killed.
	StopTimeout time.Duration
	// RoomBuffer is how many client messages wait for a room before
	// senders block. It also bounds what else clients make wait: the
	// lobby events waiting for a room (quick joins and user variable
	// changes), and the room creations under way for a game. A client
	// past either bound gets rate_limited.
	RoomBuffer int

	// The limits below bound how many rooms are open at once, the room
	// creations under way included. A client that would create one past a
	// limit gets rate_limited. Joining a room is never refused for them, and
	// rooms taken over from another core count but are always kept. A
	// negative value turns a limit off.

	// MaxRooms bounds the rooms of all games together.
	MaxRooms int
	// MaxWASMRooms bounds the rooms of all WASM games together, each of
	// which runs an instance with its own memory inside the core. They count
	// towards MaxRooms too.
	MaxWASMRooms int
	// MaxRoomsPerSession is how many rooms a client session may be in and
	// still create another.
	MaxRoomsPerSession int

	// WASMMemoryMB caps the memory of one WASM instance, in MiB, from
	// MinWASMMemoryMB to MaxWASMMemoryMB. It cannot be turned off.
	WASMMemoryMB int
}

func (c Config) withDefaults() (Config, error) {
	if c.Bus == nil || c.Registry == nil {
		return c, errors.New("runtime: Config.Bus and Config.Registry are required")
	}
	if c.AdminToken != "" && len(c.AdminToken) < MinAdminTokenLen {
		return c, fmt.Errorf("runtime: Config.AdminToken is shorter than %d bytes", MinAdminTokenLen)
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	setDefault(&c.CallTimeout, DefaultCallTimeout)
	setDefault(&c.WriteTimeout, DefaultWriteTimeout)
	setDefault(&c.StartTimeout, DefaultStartTimeout)
	setDefault(&c.RestartDelay, DefaultRestartDelay)
	setDefault(&c.MaxRestartDelay, DefaultMaxRestartDelay)
	setDefault(&c.StopTimeout, DefaultStopTimeout)
	setDefault(&c.RoomBuffer, DefaultRoomBuffer)
	setLimit(&c.MaxRooms, DefaultMaxRooms)
	setLimit(&c.MaxWASMRooms, DefaultMaxWASMRooms)
	setLimit(&c.MaxRoomsPerSession, DefaultMaxRoomsPerSession)
	setDefault(&c.WASMMemoryMB, DefaultWASMMemoryMB)
	if c.WASMMemoryMB < MinWASMMemoryMB || c.WASMMemoryMB > MaxWASMMemoryMB {
		return c, fmt.Errorf("runtime: Config.WASMMemoryMB is not between %d and %d", MinWASMMemoryMB, MaxWASMMemoryMB)
	}
	return c, nil
}

func setDefault[T comparable](v *T, def T) {
	var zero T
	if *v == zero {
		*v = def
	}
}

// setLimit is setDefault for a limit that a negative value turns off, by
// making it larger than anything it is compared with.
func setLimit(v *int, def int) {
	setDefault(v, def)
	if *v < 0 {
		*v = math.MaxInt
	}
}

// Runtime hosts games: it starts or attaches to each game process and
// keeps it running, loads each WASM game's module, creates rooms and
// carries events and host calls between the games, their rooms and their
// players. A game process that crashes or drops its connection closes only
// its own rooms, and the runtime starts or reaches it again; a WASM
// instance that fails closes only its room. It also answers the lobby
// requests clients send to the server itself.
type Runtime struct {
	cfg        Config
	router     *router.Router
	games      []*game
	server     bus.Subscription
	serverDone chan struct{} // closed once serveServer has returned

	// createMu makes the check of the room limits and the start of a
	// creation one step. It is taken before any game's or room's mu.
	createMu  sync.Mutex
	creations map[*creation]struct{} // the room creations under way

	mu    sync.Mutex
	users map[string]*user // what the lobby keeps about each session
	wasm  *wasmEngine      // runs the WASM games; nil until one loads
}

// New returns a runtime for the games in specs. Each game answers on its
// bus address from now on, telling clients it is not running until Run
// connects it.
func New(cfg Config, specs []Spec) (*Runtime, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	rt := &Runtime{cfg: cfg, router: router.New(cfg.Bus), serverDone: make(chan struct{}),
		creations: make(map[*creation]struct{}), users: make(map[string]*user)}
	if rt.server, err = cfg.Bus.Subscribe(bus.Server, cfg.RoomBuffer); err != nil {
		return nil, err
	}
	go rt.serveServer()
	ids := make(map[uint64]bool)
	names := make(map[string]bool)
	for _, s := range specs {
		switch {
		case s.ID == 0 || s.Name == "" || (s.Socket == "") == (s.WASM == ""):
			err = fmt.Errorf("runtime: game %q needs an ID, a name, and a socket or a WASM module", s.Name)
		case s.isWASM() && s.Command != "":
			err = fmt.Errorf("runtime: game %q is a WASM module and cannot have a command", s.Name)
		case ids[s.ID]:
			err = fmt.Errorf("runtime: game ID %d is used twice", s.ID)
		case names[s.Name]:
			err = fmt.Errorf("runtime: game name %q is used twice", s.Name)
		}
		if err != nil {
			rt.closeGames()
			return nil, err
		}
		ids[s.ID], names[s.Name] = true, true
		if s.isWASM() {
			if _, err = rt.wasmEngine(); err != nil {
				rt.closeGames()
				return nil, err
			}
		}
		g, err := newGame(rt, s)
		if err != nil {
			rt.closeGames()
			return nil, err
		}
		rt.games = append(rt.games, g)
	}
	return rt, nil
}

// Close releases a runtime that will not run: its games and the server
// stop answering at their addresses. Call it instead of Run, not after.
func (rt *Runtime) Close() { rt.closeGames() }

func (rt *Runtime) closeGames() {
	for _, g := range rt.games {
		g.sub.Close()
		<-g.busDone
	}
	rt.stopServer()
	rt.closeWASM()
}

// stopServer stops answering at the server's address.
func (rt *Runtime) stopServer() {
	rt.server.Close()
	<-rt.serverDone
}

// wasmEngine returns the engine WASM games run on, starting it with the
// first one.
func (rt *Runtime) wasmEngine() (*wasmEngine, error) {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.wasm == nil {
		e, err := newWASMEngine(context.Background(), rt.cfg.WASMCache, rt.cfg.WASMMemoryMB)
		if err != nil {
			return nil, err
		}
		rt.wasm = e
	}
	return rt.wasm, nil
}

func (rt *Runtime) closeWASM() {
	rt.mu.Lock()
	e := rt.wasm
	rt.wasm = nil
	rt.mu.Unlock()
	if e != nil {
		e.close()
	}
}

// Run keeps every game running and answers lobby requests until ctx ends.
// It then closes the games' rooms, telling each game, stops the processes
// it started, frees the WASM games and returns. A Runtime runs once.
func (rt *Runtime) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, g := range rt.games {
		wg.Go(func() { g.run(ctx) })
	}
	<-ctx.Done() // the lobby serves until then, with or without games
	wg.Wait()
	rt.stopServer()
	rt.closeWASM()
}

// sessionLive reports whether a client session is still live, as far as
// the runtime can tell.
func (rt *Runtime) sessionLive(session string) bool {
	return rt.cfg.SessionLive == nil || rt.cfg.SessionLive(session)
}

// SessionEnded takes the player of an ended client session out of every
// room it was in. A session that is only dropped, and may still resume,
// has not ended.
func (rt *Runtime) SessionEnded(session string) {
	rt.forgetUser(session)
	for _, g := range rt.games {
		g.sessionEnded(session)
	}
}
