package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/bymiti/mtserver/internal/runtime"
)

// adminTimeout bounds one admin request, such as a version load.
const adminTimeout = time.Minute

// versionJSON is a loaded game version in the admin API.
type versionJSON struct {
	Number       uint64   `json:"number"`
	GameVersion  string   `json:"game_version"`
	StateVersion uint64   `json:"state_version"`
	Location     string   `json:"location"`
	Current      bool     `json:"current"`
	Draining     bool     `json:"draining"`
	Running      bool     `json:"running"`
	Rooms        []uint64 `json:"rooms"`
}

// gameJSON is a game and its loaded versions in the admin API.
type gameJSON struct {
	ID       uint64        `json:"id"`
	Name     string        `json:"name"`
	Versions []versionJSON `json:"versions"`
}

// loadJSON is the body of a version load: exactly one of the three.
type loadJSON struct {
	Spawn  string `json:"spawn"`  // a command the core starts
	Attach string `json:"attach"` // the socket of a running game process
	WASM   string `json:"wasm"`   // the path of a WASM module
}

func toVersionJSON(v runtime.VersionStatus) versionJSON {
	return versionJSON{
		Number: v.Number, GameVersion: v.GameVersion, StateVersion: v.StateVersion, Location: v.Location,
		Current: v.Current, Draining: v.Draining, Running: v.Running, Rooms: v.Rooms,
	}
}

// adminHandler serves the admin API, which needs token as its bearer
// token:
//
//	GET    /games                      lists the games and their versions
//	POST   /games/{id}/versions        loads a version: {"spawn"|"attach"|"wasm": "..."}
//	DELETE /games/{id}/versions/{n}    unloads version n now, closing its rooms
func adminHandler(rt *runtime.Runtime, token string, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /games", func(w http.ResponseWriter, _ *http.Request) {
		games := []gameJSON{}
		for _, g := range rt.Games() {
			gj := gameJSON{ID: g.ID, Name: g.Name, Versions: []versionJSON{}}
			for _, v := range g.Versions {
				gj.Versions = append(gj.Versions, toVersionJSON(v))
			}
			games = append(games, gj)
		}
		writeJSON(w, http.StatusOK, map[string]any{"games": games})
	})
	mux.HandleFunc("POST /games/{id}/versions", func(w http.ResponseWriter, r *http.Request) {
		id, ok := pathUint(w, r, "id")
		if !ok {
			return
		}
		var body loadJSON
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, "the body is not a version to load: "+err.Error())
			return
		}
		var spec runtime.Spec
		n := 0
		if body.Spawn != "" {
			spec.Command, n = body.Spawn, n+1
		}
		if body.Attach != "" {
			spec.Socket, n = body.Attach, n+1
		}
		if body.WASM != "" {
			spec.WASM, n = body.WASM, n+1
		}
		if n != 1 {
			writeError(w, http.StatusBadRequest, `give exactly one of "spawn", "attach" and "wasm"`)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), adminTimeout)
		defer cancel()
		v, err := rt.LoadVersion(ctx, id, spec)
		if err != nil {
			logger.Warn("admin: loading a version failed", "game", id, "err", err)
			writeError(w, statusFor(err, http.StatusUnprocessableEntity), err.Error())
			return
		}
		logger.Info("admin: loaded a game version", "game", id, "version", v.Number, "location", v.Location)
		writeJSON(w, http.StatusCreated, toVersionJSON(v))
	})
	mux.HandleFunc("DELETE /games/{id}/versions/{n}", func(w http.ResponseWriter, r *http.Request) {
		id, ok := pathUint(w, r, "id")
		if !ok {
			return
		}
		n, ok := pathUint(w, r, "n")
		if !ok {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), adminTimeout)
		defer cancel()
		if err := rt.UnloadVersion(ctx, id, n); err != nil {
			writeError(w, statusFor(err, http.StatusInternalServerError), err.Error())
			return
		}
		logger.Info("admin: unloaded a game version", "game", id, "version", n)
		w.WriteHeader(http.StatusNoContent)
	})
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			writeError(w, http.StatusUnauthorized, "a bearer token is needed")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// statusFor maps a version management error to an HTTP status.
func statusFor(err error, otherwise int) int {
	switch {
	case errors.Is(err, runtime.ErrNoGame), errors.Is(err, runtime.ErrNoVersion):
		return http.StatusNotFound
	case errors.Is(err, runtime.ErrCurrentVersion), errors.Is(err, runtime.ErrVersionLoading), errors.Is(err, runtime.ErrClosing):
		return http.StatusConflict
	}
	return otherwise
}

func pathUint(w http.ResponseWriter, r *http.Request, name string) (uint64, bool) {
	n, err := strconv.ParseUint(r.PathValue(name), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, name+" is not a number")
		return 0, false
	}
	return n, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, text string) {
	writeJSON(w, status, map[string]string{"error": text})
}
