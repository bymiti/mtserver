package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"
)

// gamesReadyTimeout bounds how long a test server may take to bring its
// games up. Compiling a WASM module under the race detector takes most of
// it on a slow machine.
const gamesReadyTimeout = 2 * time.Minute

// waitGamesRunning polls the admin API at addr until every version of
// every game is running. The server must use testAdminToken.
func waitGamesRunning(t *testing.T, addr string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), gamesReadyTimeout)
	defer cancel()
	for {
		games, err := listGames(ctx, addr)
		if err == nil && allRunning(games) {
			return
		}
		if err != nil && ctx.Err() == nil {
			t.Fatalf("listing the games: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("the games are not all running after %v: %+v, %v", gamesReadyTimeout, games, err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func listGames(ctx context.Context, addr string) ([]gameJSON, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/games", http.NoBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /games: %s", resp.Status)
	}
	var list struct {
		Games []gameJSON `json:"games"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		return nil, err
	}
	return list.Games, nil
}

// allRunning reports whether there are games and each has versions, all
// of them running.
func allRunning(games []gameJSON) bool {
	for _, g := range games {
		if len(g.Versions) == 0 {
			return false
		}
		for _, v := range g.Versions {
			if !v.Running {
				return false
			}
		}
	}
	return len(games) > 0
}

func TestAllRunning(t *testing.T) {
	up, down := versionJSON{Running: true}, versionJSON{}
	for _, tc := range []struct {
		name  string
		games []gameJSON
		want  bool
	}{
		{"no games", nil, false},
		{"no versions", []gameJSON{{Versions: []versionJSON{up}}, {}}, false},
		{"one version down", []gameJSON{{Versions: []versionJSON{up}}, {Versions: []versionJSON{up, down}}}, false},
		{"all up", []gameJSON{{Versions: []versionJSON{up}}, {Versions: []versionJSON{up, up}}}, true},
	} {
		if got := allRunning(tc.games); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
