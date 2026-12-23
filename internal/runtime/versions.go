package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
)

// Errors of version management.
var (
	ErrNoGame         = errors.New("runtime: no such game")
	ErrNoVersion      = errors.New("runtime: no such game version")
	ErrCurrentVersion = errors.New("runtime: the version is the game's current one")
	ErrVersionLoading = errors.New("runtime: the version is still loading")
	ErrClosing        = errors.New("runtime: the game is shutting down")
)

// VersionStatus describes one loaded version of a game.
type VersionStatus struct {
	// Number is the version's number within its game, from 1, counting
	// every version loaded.
	Number uint64
	// GameVersion and StateVersion are what the game declared, once it
	// has come up.
	GameVersion  string
	StateVersion uint64
	// Location is where its rooms run: process:<socket> or wasm:<path>.
	Location string
	// Current means new rooms start on it.
	Current bool
	// Draining means a newer version took over; it unloads once its last
	// room ends.
	Draining bool
	// Running means its game process is connected, or its module loaded.
	Running bool
	// Rooms lists its open rooms, in ascending ID order.
	Rooms []uint64
}

// GameStatus describes a game and its loaded versions.
type GameStatus struct {
	ID       uint64
	Name     string
	Versions []VersionStatus // oldest first
}

// Games describes every game and its loaded versions.
func (rt *Runtime) Games() []GameStatus {
	out := make([]GameStatus, 0, len(rt.games))
	for _, g := range rt.games {
		g.mu.Lock()
		gs := GameStatus{ID: g.id, Name: g.name}
		for _, v := range g.versions {
			gs.Versions = append(gs.Versions, g.statusLocked(v))
		}
		g.mu.Unlock()
		out = append(out, gs)
	}
	return out
}

func (g *game) statusLocked(v *version) VersionStatus {
	s := VersionStatus{
		Number: v.n, GameVersion: v.info.version, StateVersion: v.info.stateVersion,
		Location: v.location(), Current: v == g.current, Draining: v.draining,
		Running: v.conn != nil || v.module != nil, Rooms: []uint64{},
	}
	for _, r := range g.rooms {
		if r.v == v {
			s.Rooms = append(s.Rooms, r.id)
		}
	}
	slices.Sort(s.Rooms)
	return s
}

func (rt *Runtime) game(id uint64) *game {
	for _, g := range rt.games {
		if g.id == id {
			return g
		}
	}
	return nil
}

// LoadVersion loads a new version of game id beside the ones it runs, as
// spec says: a game process the runtime starts (Command) or attaches to
// (Socket), or a WASM module. spec's ID and Name are the game's. A started
// process with no Socket listens at game-<id>-<number>.sock beside the
// store socket.
//
// Once the version is up, new rooms start on it, and the version it
// replaces drains: its rooms stay until they end, and then it unloads. A
// version that does not come up within StartTimeout and CallTimeout, or
// before ctx ends, is dropped, and the current version stays.
func (rt *Runtime) LoadVersion(ctx context.Context, id uint64, spec Spec) (VersionStatus, error) {
	g := rt.game(id)
	if g == nil {
		return VersionStatus{}, ErrNoGame
	}
	spec.ID, spec.Name = g.id, g.name
	switch {
	case spec.isWASM() && (spec.Command != "" || spec.Socket != ""):
		return VersionStatus{}, errors.New("runtime: a WASM version has no command or socket")
	case !spec.isWASM() && spec.Command == "" && spec.Socket == "":
		return VersionStatus{}, errors.New("runtime: a version needs a command, a socket or a WASM module")
	case spec.Command != "" && spec.Socket == "" && rt.cfg.StoreSocket == "":
		return VersionStatus{}, errors.New("runtime: a started game process needs the store socket")
	}

	// A version's socket may be one an earlier core's process still holds
	// until the game has stopped those.
	select {
	case <-g.reclaimed:
	case <-ctx.Done():
		return VersionStatus{}, ctx.Err()
	}
	g.mu.Lock()
	if g.closing {
		g.mu.Unlock()
		return VersionStatus{}, ErrClosing
	}
	if spec.Command != "" && spec.Socket == "" {
		spec.Socket = filepath.Join(filepath.Dir(rt.cfg.StoreSocket), fmt.Sprintf("game-%d-%d.sock", g.id, g.lastN+1))
	}
	v := g.addVersionLocked(spec)
	v.strict, v.loading = true, true
	g.mu.Unlock()
	v.log.Info("loading game version", "location", v.location())
	v.start()

	t := time.NewTimer(rt.cfg.StartTimeout + rt.cfg.CallTimeout)
	defer t.Stop()
	var err error
	select {
	case <-v.ready:
	case <-v.done:
		err = cmp.Or(v.err, errors.New("the version stopped"))
	case <-t.C:
		err = errors.New("the version did not come up in time")
	case <-ctx.Done():
		err = ctx.Err()
	}
	// Whether the version goes live is decided in one g.mu section: a
	// handover or shutdown that has begun has made the game closing, and
	// leaves out and stops a version still loading.
	g.mu.Lock()
	closing := g.closing
	if err == nil && !closing {
		v.loading = false
		old := g.current
		g.current = v
		if old != nil {
			old.draining = true
			old.log.Info("game version draining", "next", v.n)
			if old.refs == 0 {
				old.cancel()
			}
		}
		st := g.statusLocked(v)
		g.mu.Unlock()
		return st, nil
	}
	g.mu.Unlock()
	v.stop()
	if closing {
		return VersionStatus{}, ErrClosing
	}
	return VersionStatus{}, fmt.Errorf("runtime: loading a version of %s: %w", g.name, err)
}

// UnloadVersion unloads version n of game id now: its rooms close,
// telling the game, and then the version stops. The current version
// cannot be unloaded; load another to replace it. Nor can one that
// LoadVersion is still loading, as it is about to become the current one.
func (rt *Runtime) UnloadVersion(ctx context.Context, id, n uint64) error {
	g := rt.game(id)
	if g == nil {
		return ErrNoGame
	}
	g.mu.Lock()
	var v *version
	for _, x := range g.versions {
		if x.n == n {
			v = x
		}
	}
	if v == nil {
		g.mu.Unlock()
		return ErrNoVersion
	}
	if v == g.current {
		g.mu.Unlock()
		return ErrCurrentVersion
	}
	if v.loading {
		g.mu.Unlock()
		return ErrVersionLoading
	}
	v.draining = true
	var rooms []*room
	for _, r := range g.rooms {
		if r.v == v {
			rooms = append(rooms, r)
		}
	}
	g.mu.Unlock()
	v.log.Info("unloading game version", "rooms", len(rooms))
	for _, r := range rooms {
		r.requestClose(contract.ReasonShutdown)
	}
	for _, r := range rooms {
		select {
		case <-r.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	v.cancel()
	select {
	case <-v.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
