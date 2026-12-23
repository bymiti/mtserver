package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
	"github.com/bymiti/mtserver/internal/storeapi"
	"github.com/bymiti/mtserver/internal/testclient"
)

// adminCall sends an admin API request and returns the status and the
// decoded JSON answer, if any.
func adminCall(t *testing.T, addr, token, method, path string, body any) (int, any) {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(testContext(t), method, "http://"+addr+path, r)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("%s %s: %v in %q", method, path, err, raw)
		}
	}
	return resp.StatusCode, out
}

// gameVersions returns the versions the admin API lists for game id.
func gameVersions(t *testing.T, addr string, id uint64) []versionJSON {
	t.Helper()
	req, _ := http.NewRequestWithContext(testContext(t), http.MethodGet, "http://"+addr+"/games", nil)
	req.Header.Set("Authorization", "Bearer "+testAdminToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /games: %s", resp.Status)
	}
	var list struct {
		Games []gameJSON `json:"games"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
		t.Fatal(err)
	}
	for _, g := range list.Games {
		if g.ID == id {
			return g.Versions
		}
	}
	t.Fatalf("game %d is not listed: %+v", id, list.Games)
	return nil
}

// waitFor polls cond until it holds, failing the test after 20 seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// finishMatch plays room, where X (ada) holds 4 and O (bob) holds 0 and X
// is to move, to X's win down the middle column, and returns the stored
// match ID.
func finishMatch(t *testing.T, room protocol.Target, ada, bob *ticTacToePlayer) uint64 {
	t.Helper()
	play(t, room, ada, bob, 1, 2)
	if m := ada.move(room, 7); m.Kind != protocol.KindReply {
		t.Fatalf("move: %v", m.Body)
	}
	for _, p := range []*ticTacToePlayer{ada, bob} {
		p.expect(room, "moved")
	}
	return expectOver(t, room, ada.id(), "line", ada, bob)
}

// TestGameVersionUpdate loads a new version of a started game through the
// admin API while a match runs on the old one: new rooms start on the new
// version's process, the match on the old one plays to the end on the
// same connections, and the old version then unloads and its process
// stops.
func TestGameVersionUpdate(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	bin := buildTicTacToe(t, dir)
	nextCmd := filepath.Join(dir, "next.sh")
	script := "#!/bin/sh\nexec " + strconv.Quote(bin) + " -version 1.1.0\n"
	if err := os.WriteFile(nextCmd, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	nextArgs := []string{bin, "-version", "1.1.0"}
	storeSock := filepath.Join(dir, "store.sock")
	matches := deleteMatchesAtEnd(t, pgURL)

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan listening, 1)
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, envMap(map[string]string{
			envPostgresURL: pgURL,
			envRedisURL:    redisURL,
			envTCPAddr:     "127.0.0.1:0",
			envWSAddr:      "127.0.0.1:0",
			envUDPAddr:     "127.0.0.1:0",
			envStoreSocket: storeSock,
			envAdminToken:  testAdminToken,
			envAdminAddr:   "127.0.0.1:0",
			envGames:       "1:tictactoe:spawn:" + bin,
		}), slog.New(slog.NewTextHandler(io.Discard, nil)), func(l listening) { ready <- l })
	}()
	var addrs listening
	select {
	case addrs = <-ready:
	case err := <-done:
		t.Fatalf("run: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the server did not start")
	}
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("run: %v", err)
		}
	}()
	admin := addrs.admin

	if status, _ := adminCall(t, admin, "", http.MethodGet, "/games", nil); status != http.StatusUnauthorized {
		t.Fatalf("GET /games without the token: %d", status)
	}
	if status, _ := adminCall(t, admin, "not-the-token", http.MethodGet, "/games", nil); status != http.StatusUnauthorized {
		t.Fatalf("GET /games with a wrong token: %d", status)
	}

	tcp := testclient.TCP(addrs.tcp)
	ws := testclient.WebSocket("ws://" + addrs.ws + "/")
	ada, bob := connectPlayer(t, tcp), connectPlayer(t, ws)
	oldRoom := startMatch(t, spawnedGame, ada, bob)
	play(t, oldRoom, ada, bob, 4, 0)
	oldPIDs := processesOf(t, bin)
	if len(oldPIDs) != 1 {
		t.Fatalf("game processes %v, want one", oldPIDs)
	}

	status, got := adminCall(t, admin, testAdminToken, http.MethodPost, "/games/1/versions", map[string]any{"spawn": nextCmd})
	if status != http.StatusCreated {
		t.Fatalf("loading a version: %d %v", status, got)
	}
	loaded := got.(map[string]any)
	if loaded["number"] != float64(2) || loaded["game_version"] != "1.1.0" || loaded["current"] != true {
		t.Fatalf("loaded %v", loaded)
	}
	vs := gameVersions(t, admin, spawnedGame)
	if len(vs) != 2 || !vs[0].Draining || vs[0].Current || !slices.Equal(vs[0].Rooms, []uint64{oldRoom.ID}) ||
		vs[1].Draining || !vs[1].Current || len(vs[1].Rooms) != 0 || vs[0].GameVersion != "1.0.0" {
		t.Fatalf("versions after the load: %+v", vs)
	}
	if status, _ := adminCall(t, admin, testAdminToken, http.MethodDelete, "/games/1/versions/2", nil); status != http.StatusConflict {
		t.Fatalf("unloading the current version: %d", status)
	}
	if status, _ := adminCall(t, admin, testAdminToken, http.MethodPost, "/games/9/versions", map[string]any{"spawn": nextCmd}); status != http.StatusNotFound {
		t.Fatalf("loading a version of an unknown game: %d", status)
	}
	if status, _ := adminCall(t, admin, testAdminToken, http.MethodPost, "/games/1/versions", map[string]any{"spawn": nextCmd, "wasm": "x.wasm"}); status != http.StatusBadRequest {
		t.Fatalf("loading two kinds of version at once: %d", status)
	}

	// A new match starts on the new version's process.
	cy, dan := connectPlayer(t, tcp), connectPlayer(t, ws)
	newRoom := startMatch(t, spawnedGame, cy, dan)
	play(t, newRoom, cy, dan, 4, 0)
	newPIDs := processesOf(t, nextArgs...)
	if len(newPIDs) != 1 {
		t.Fatalf("new version processes %v, want one", newPIDs)
	}
	if vs := gameVersions(t, admin, spawnedGame); !slices.Equal(vs[1].Rooms, []uint64{newRoom.ID}) {
		t.Fatalf("versions with the new match: %+v", vs)
	}

	// The old match plays to the end, its result stored, and the old
	// version then unloads.
	*matches = append(*matches, finishMatch(t, oldRoom, ada, bob))
	waitFor(t, "the old version to unload", func() bool {
		vs := gameVersions(t, admin, spawnedGame)
		return len(vs) == 1 && vs[0].Number == 2
	})
	waitFor(t, "the old version's process to stop", func() bool { return len(processesOf(t, bin)) == 0 })
	if got := processesOf(t, nextArgs...); !slices.Equal(got, newPIDs) {
		t.Fatalf("new version processes %v, want %v", got, newPIDs)
	}
	*matches = append(*matches, finishMatch(t, newRoom, cy, dan))
}

// startedLine is the log line a core writes once it serves.
var startedLine = regexp.MustCompile(`msg="mtserver started" tcp=(\S+) websocket=(\S+) udp=\S+ store_socket=(\S*) admin=(\S*)`)

// supervisorProcess is "mtserver supervise" running as a child
// process, its output in a file.
type supervisorProcess struct {
	cmd  *exec.Cmd
	out  string // the output file
	done chan struct{}
	err  error
}

// startSupervisor runs "server supervise" with extra added to the
// environment, listening for clients on free ports. When the test ends, the
// supervisor is killed with every core and every process of the games,
// whose command lines are given.
func startSupervisor(t *testing.T, server string, games []string, extra ...string) *supervisorProcess {
	t.Helper()
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "MTSERVER_") {
			env = append(env, kv)
		}
	}
	env = append(env, envTCPAddr+"=127.0.0.1:0", envWSAddr+"=127.0.0.1:0", envUDPAddr+"=127.0.0.1:0")
	env = append(env, extra...)
	outFile, err := os.Create(filepath.Join(filepath.Dir(server), "out.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = outFile.Close() }()
	p := &supervisorProcess{out: outFile.Name(), done: make(chan struct{})}
	p.cmd = exec.CommandContext(context.Background(), server, "supervise") // stopped by the test, by signal
	p.cmd.Env = env
	p.cmd.Stdout, p.cmd.Stderr = outFile, outFile
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		// Whatever is left, cores in their own process groups and game
		// processes included, is killed.
		_ = p.cmd.Process.Kill()
		<-p.done
		pids := processesOf(t, server)
		for _, g := range games {
			pids = append(pids, processesOf(t, strings.Fields(g)...)...)
		}
		for _, pid := range pids {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	return p
}

func (p *supervisorProcess) output(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(p.out)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// waitLog waits until the output has n lines containing s.
func (p *supervisorProcess) waitLog(t *testing.T, s string, n int) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for strings.Count(p.output(t), s) < n {
		select {
		case <-p.done:
			t.Fatalf("the supervisor exited (%v) waiting for %q\n%s", p.err, s, p.output(t))
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %q\n%s", s, p.output(t))
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// expectBye reads until the server's bye, which must ask the client to
// resume.
func (p *ticTacToePlayer) expectBye() {
	p.t.Helper()
	for {
		m, err := p.c.NextSession(testContext(p.t))
		if err != nil {
			p.t.Fatalf("waiting for the bye: %v", err)
		}
		if m.Kind == protocol.KindBye {
			bye, err := protocol.ParseBye(m)
			if err != nil || !bye.Resume {
				p.t.Fatalf("bye %+v, %v", bye, err)
			}
			return
		}
		p.t.Fatalf("got %s %q before the bye", m.Kind, m.Name)
	}
}

func (p *ticTacToePlayer) resume() {
	p.t.Helper()
	id := p.id()
	if _, err := p.c.Resume(testContext(p.t)); err != nil {
		p.t.Fatalf("resume: %v", err)
	}
	if p.id() != id {
		p.t.Fatalf("resumed as session %s, want %s", p.id(), id)
	}
}

// TestCoreUpdate runs the real binary under the supervisor and updates
// the core three times in the middle of a match. A new core that fails leaves
// the running one serving, with no client noticing. A new core that
// comes up takes over the listening sockets, the sessions and the rooms:
// the game process keeps running, each client resumes its session with
// its token, one player moves before the other has resumed, the match
// plays to the end and its result is stored. The admin API carries on
// at its address, and the core that took over hands over in turn.
func TestCoreUpdate(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	server := buildServer(t, dir)
	game := buildTicTacToe(t, dir)
	// The core runs through a script that fails while a marker file
	// exists, standing in for a broken build.
	fail := filepath.Join(dir, "fail")
	coreCmd := filepath.Join(dir, "core.sh")
	script := "#!/bin/sh\n[ -e " + strconv.Quote(fail) + " ] && exit 1\nexec " + strconv.Quote(server) + "\n"
	if err := os.WriteFile(coreCmd, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	matches := deleteMatchesAtEnd(t, pgURL)

	p := startSupervisor(t, server, []string{game},
		envPostgresURL+"="+pgURL,
		envRedisURL+"="+redisURL,
		envStoreSocket+"="+filepath.Join(dir, "store.sock"),
		envHandoverSocket+"="+filepath.Join(dir, "handover.sock"),
		envAdminToken+"="+testAdminToken,
		envAdminAddr+"=127.0.0.1:0",
		envCoreCommand+"="+coreCmd,
		envGames+"=1:tictactoe:spawn:"+game,
	)

	p.waitLog(t, `msg="mtserver started"`, 1)
	m := startedLine.FindStringSubmatch(p.output(t))
	if m == nil {
		t.Fatalf("no start line in\n%s", p.output(t))
	}
	tcpAddr, wsAddr, storeSock, admin := m[1], m[2], m[3], m[4]
	ada := connectPlayer(t, testclient.TCP(tcpAddr))
	bob := connectPlayer(t, testclient.WebSocket("ws://"+wsAddr+"/"))
	room := startMatch(t, spawnedGame, ada, bob)
	play(t, room, ada, bob, 4, 0)
	gamePIDs := processesOf(t, game)
	if len(gamePIDs) != 1 {
		t.Fatalf("game processes %v, want one", gamePIDs)
	}
	cores := processesOf(t, server)
	if len(cores) != 1 {
		t.Fatalf("cores %v, want one", cores)
	}

	// A new core that fails changes nothing.
	if err := os.WriteFile(fail, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	p.waitLog(t, "the new core failed", 1)
	if err := os.Remove(fail); err != nil {
		t.Fatal(err)
	}
	play(t, room, ada, bob, 1)
	if got := processesOf(t, server); !slices.Equal(got, cores) {
		t.Fatalf("cores %v after a failed update, want %v", got, cores)
	}

	// A new core that comes up takes over in the middle of the match.
	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	ada.expectBye()
	bob.expectBye()
	p.waitLog(t, "core updated", 1)
	if got := processesOf(t, server); len(got) != 1 || got[0] == cores[0] {
		t.Fatalf("cores %v after the update, want one other than %v", got, cores)
	}

	// O moves before X has resumed; X hears of it on resuming.
	bob.resume()
	if m := bob.move(room, 2); m.Kind != protocol.KindReply {
		t.Fatalf("move after the update: %s %v", m.Kind, m.Body)
	}
	want := map[string]any{"player": bob.id(), "mark": "O", "cell": uint64(2), "turn": ada.id()}
	if got := bob.expect(room, "moved"); !reflect.DeepEqual(got, want) {
		t.Fatalf("moved %v, want %v", got, want)
	}
	ada.resume()
	if got := ada.expect(room, "moved"); !reflect.DeepEqual(got, want) {
		t.Fatalf("moved %v, want %v", got, want)
	}
	if m := ada.move(room, 7); m.Kind != protocol.KindReply {
		t.Fatalf("move: %v", m.Body)
	}
	for _, pl := range []*ticTacToePlayer{ada, bob} {
		pl.expect(room, "moved")
	}
	matchID := expectOver(t, room, ada.id(), "line", ada, bob)
	*matches = append(*matches, matchID)
	if got := processesOf(t, game); !slices.Equal(got, gamePIDs) {
		t.Fatalf("game processes %v after the update, want %v", got, gamePIDs)
	}

	// The result went to the store through the new core, which serves the
	// store socket and the admin API where the old one did.
	sc, err := storeapi.Dial(testContext(t), storeSock)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sc.Close() }()
	got, err := sc.Call(testContext(t), storeapi.CallGetMatch, map[string]any{"id": matchID})
	if err != nil {
		t.Fatalf("match.get: %v", err)
	}
	stored, _ := got.(map[string]any)
	if stored["room"] != room.ID || !reflect.DeepEqual(stored["players"], []any{ada.id(), bob.id()}) {
		t.Fatalf("stored match %v", stored)
	}
	vs := gameVersions(t, admin, spawnedGame)
	if len(vs) != 1 || !vs[0].Running || !vs[0].Current {
		t.Fatalf("versions after the update: %+v", vs)
	}

	// A new match runs on the same game process, and the core that took
	// over hands it over again in the middle of it.
	cy, dan := connectPlayer(t, testclient.TCP(tcpAddr)), connectPlayer(t, testclient.WebSocket("ws://"+wsAddr+"/"))
	second := startMatch(t, spawnedGame, cy, dan)
	play(t, second, cy, dan, 4, 0)
	updated := processesOf(t, server)
	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	cy.expectBye()
	dan.expectBye()
	p.waitLog(t, "core updated", 2)
	if got := processesOf(t, server); len(got) != 1 || got[0] == updated[0] || got[0] == cores[0] {
		t.Fatalf("cores %v after the second update, want one other than %v and %v", got, cores, updated)
	}
	cy.resume()
	dan.resume()
	*matches = append(*matches, finishMatch(t, second, cy, dan))
	if got := processesOf(t, game); !slices.Equal(got, gamePIDs) {
		t.Fatalf("game processes %v, want %v", got, gamePIDs)
	}

	// Stopping the supervisor stops the core, which stops the game
	// process it adopted.
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		t.Fatalf("the supervisor did not stop\n%s", p.output(t))
	}
	if p.err != nil {
		t.Fatalf("supervisor: %v\n%s", p.err, p.output(t))
	}
	waitFor(t, "the game process to stop", func() bool { return len(processesOf(t, game)) == 0 })
	if got := processesOf(t, server); len(got) != 0 {
		t.Fatalf("cores %v left running", got)
	}
}

// TestCoreUpdateFailsAfterFreeze lets a new core fail after the running
// core has frozen and sent it everything, as a core whose games do not
// match the rooms it is handed fails: it never serves, and the running
// core takes back what it handed over and serves on, so its clients
// resume their sessions there and play on. A core that comes up next then
// takes over as usual.
func TestCoreUpdateFailsAfterFreeze(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	game := buildTicTacToe(t, dir)
	t.Cleanup(func() {
		for _, pid := range processesOf(t, game) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	matches := deleteMatchesAtEnd(t, pgURL)
	storeSock := filepath.Join(dir, "store.sock")
	env := map[string]string{
		envPostgresURL:    pgURL,
		envRedisURL:       redisURL,
		envTCPAddr:        "127.0.0.1:0",
		envWSAddr:         "127.0.0.1:0",
		envUDPAddr:        "127.0.0.1:0",
		envStoreSocket:    storeSock,
		envHandoverSocket: filepath.Join(dir, "handover.sock"),
		envGames:          "1:tictactoe:spawn:" + game,
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	// start runs a core with env changed by change, and returns where it
	// serves each time it starts serving, and its result.
	start := func(change map[string]string) (<-chan listening, <-chan error) {
		e := maps.Clone(env)
		maps.Copy(e, change)
		ready := make(chan listening, 4)
		done := make(chan error, 1)
		go func() { done <- run(ctx, envMap(e), logger, func(l listening) { ready <- l }) }()
		return ready, done
	}
	wait := func(ready <-chan listening, done <-chan error) listening {
		t.Helper()
		select {
		case l := <-ready:
			return l
		case err := <-done:
			t.Fatalf("run: %v", err)
		case <-time.After(30 * time.Second):
			t.Fatal("the core did not start serving")
		}
		return listening{}
	}

	firstReady, firstDone := start(nil)
	addrs := wait(firstReady, firstDone)
	tcp := testclient.TCP(addrs.tcp)
	ada, bob := connectPlayer(t, tcp), connectPlayer(t, tcp)
	room := startMatch(t, spawnedGame, ada, bob)
	play(t, room, ada, bob, 4, 0)
	gamePIDs := processesOf(t, game)

	// The core taking over knows game 1 by another name, so it cannot
	// adopt the room it is handed.
	_, badDone := start(map[string]string{envTakeOver: "true", envGames: "1:other:spawn:" + game})
	ada.expectBye()
	bob.expectBye()
	select {
	case err := <-badDone:
		if err == nil || !strings.Contains(err.Error(), "in the handover") {
			t.Fatalf("the failing core returned %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the failing core did not return")
	}
	if again := wait(firstReady, firstDone); again.tcp != addrs.tcp || again.storeSocket != storeSock {
		t.Fatalf("the running core serves again at %+v, want %+v", again, addrs)
	}
	ada.resume()
	bob.resume()
	play(t, room, ada, bob, 1)
	if got := processesOf(t, game); !slices.Equal(got, gamePIDs) {
		t.Fatalf("game processes %v, want %v", got, gamePIDs)
	}

	// A core that comes up takes over from the core that carried on.
	nextReady, nextDone := start(map[string]string{envTakeOver: "true"})
	ada.expectBye()
	bob.expectBye()
	wait(nextReady, nextDone)
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("the core that handed over returned %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the core that handed over did not return")
	}
	ada.resume()
	bob.resume()
	if m := bob.move(room, 2); m.Kind != protocol.KindReply {
		t.Fatalf("move after the update: %s %v", m.Kind, m.Body)
	}
	for _, p := range []*ticTacToePlayer{ada, bob} {
		p.expect(room, "moved")
	}
	if m := ada.move(room, 7); m.Kind != protocol.KindReply {
		t.Fatalf("move: %v", m.Body)
	}
	for _, p := range []*ticTacToePlayer{ada, bob} {
		p.expect(room, "moved")
	}
	*matches = append(*matches, expectOver(t, room, ada.id(), "line", ada, bob))
	stop()
	select {
	case err := <-nextDone:
		if err != nil {
			t.Fatalf("the core that took over returned %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the core that took over did not stop")
	}
}

// hungGame is a second tic-tac-toe game whose process a test stops with
// SIGSTOP, so it hangs with its socket open.
type hungGame struct {
	command string   // what the server starts
	args    []string // the command line of its process
}

// buildHungGame writes the second game's command into dir, running bin.
func buildHungGame(t *testing.T, dir, bin string) hungGame {
	t.Helper()
	command := filepath.Join(dir, "second.sh")
	script := "#!/bin/sh\nexec " + strconv.Quote(bin) + " -name " + secondName + "\n"
	if err := os.WriteFile(command, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return hungGame{command: command, args: []string{bin, "-name", secondName}}
}

// hang stops the game's process and returns its ID.
func (g hungGame) hang(t *testing.T) int {
	t.Helper()
	pids := processesOf(t, g.args...)
	if len(pids) != 1 {
		t.Fatalf("second game processes %v, want one", pids)
	}
	if err := syscall.Kill(pids[0], syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	return pids[0]
}

// TestUpdateWithAHungGame updates the core while the process of one of its
// two games hangs with several requests waiting. The update goes through:
// the other game's match carries on in its process with both sessions, and
// the hung game's players hear that their room is lost and play a new match
// in a fresh process.
func TestUpdateWithAHungGame(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	game := buildTicTacToe(t, dir)
	hung := buildHungGame(t, dir, game)
	t.Cleanup(func() {
		for _, pid := range append(processesOf(t, game), processesOf(t, hung.args...)...) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	})
	matches := deleteMatchesAtEnd(t, pgURL)
	env := map[string]string{
		envPostgresURL:    pgURL,
		envRedisURL:       redisURL,
		envTCPAddr:        "127.0.0.1:0",
		envWSAddr:         "127.0.0.1:0",
		envUDPAddr:        "127.0.0.1:0",
		envStoreSocket:    filepath.Join(dir, "store.sock"),
		envHandoverSocket: filepath.Join(dir, "handover.sock"),
		envGames:          "1:tictactoe:spawn:" + game + ",3:" + secondName + ":spawn:" + hung.command,
	}
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	start := func(env map[string]string) (<-chan listening, <-chan error) {
		ready := make(chan listening, 4)
		done := make(chan error, 1)
		logger := slog.New(slog.NewTextHandler(io.Discard, nil))
		go func() { done <- run(ctx, envMap(env), logger, func(l listening) { ready <- l }) }()
		return ready, done
	}
	serving := func(ready <-chan listening, done <-chan error) listening {
		t.Helper()
		select {
		case l := <-ready:
			return l
		case err := <-done:
			t.Fatalf("run: %v", err)
		case <-time.After(45 * time.Second):
			t.Fatal("the core did not start serving")
		}
		return listening{}
	}
	stopped := func(what string, done <-chan error) {
		t.Helper()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s returned %v", what, err)
			}
		case <-time.After(30 * time.Second):
			t.Fatalf("%s did not stop", what)
		}
	}

	oldReady, oldDone := start(env)
	tcp := testclient.TCP(serving(oldReady, oldDone).tcp)
	ada, bob := connectPlayer(t, tcp), connectPlayer(t, tcp)
	cy, dan := connectPlayer(t, tcp), connectPlayer(t, tcp)
	room := startMatch(t, spawnedGame, ada, bob)
	play(t, room, ada, bob, 4, 0)
	gamePIDs := processesOf(t, game)
	lost := startMatch(t, secondGame, cy, dan)
	hungPID := hung.hang(t)
	// Waiting for each of these in turn would take far longer than the next
	// core waits.
	asked := make([]uint64, 10)
	for i := range asked {
		if asked[i], err = cy.c.Request(testContext(t), lost, "move", map[string]any{"cell": uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	// The server has taken a client's messages in once it answers a later
	// one, here with an error, as it has no such request.
	cy.call(protocol.Target{}, "nothing", nil)

	takeOver := maps.Clone(env)
	takeOver[envTakeOver] = "true"
	newReady, newDone := start(takeOver)
	for _, id := range asked {
		m, err := cy.c.NextSession(testContext(t))
		if err != nil {
			t.Fatalf("waiting for the answer to %d: %v", id, err)
		}
		if e, err := protocol.ParseError(m); err != nil || m.ReplyTo != id || e.Code != protocol.CodeInternal {
			t.Fatalf("request %d got %s to %d: %v", id, m.Kind, m.ReplyTo, m.Body)
		}
	}
	for _, p := range []*ticTacToePlayer{cy, dan} {
		if closed := p.expect(lost, contract.ClientRoomClosed); closed["reason"] != contract.ReasonGameLost {
			t.Fatalf("room closed %v", closed)
		}
	}
	for _, p := range []*ticTacToePlayer{ada, bob, cy, dan} {
		p.expectBye()
	}
	serving(newReady, newDone)
	stopped("the core that handed over", oldDone)
	for _, p := range []*ticTacToePlayer{ada, bob, cy, dan} {
		p.resume()
	}

	*matches = append(*matches, finishMatch(t, room, ada, bob))
	if got := processesOf(t, game); !slices.Equal(got, gamePIDs) {
		t.Fatalf("game processes %v after the update, want %v", got, gamePIDs)
	}
	fresh := startMatch(t, secondGame, cy, dan)
	play(t, fresh, cy, dan, 4, 0)
	*matches = append(*matches, finishMatch(t, fresh, cy, dan))
	if got := processesOf(t, hung.args...); len(got) != 1 || got[0] == hungPID {
		t.Fatalf("second game processes %v, want one other than %d", got, hungPID)
	}

	stop()
	stopped("the core that took over", newDone)
	if got := append(processesOf(t, game), processesOf(t, hung.args...)...); len(got) != 0 {
		t.Fatalf("game processes %v left running", got)
	}
}

// TestStopDuringAFreeze stops a supervised server while a core update waits
// for a game that hangs. The freeze ends early, both cores exit, and no
// core or game process is left running, the hung one included.
func TestStopDuringAFreeze(t *testing.T) {
	pgURL := os.Getenv("MTSERVER_TEST_POSTGRES_URL")
	redisURL := os.Getenv("MTSERVER_TEST_REDIS_URL")
	if pgURL == "" || redisURL == "" {
		t.Skip("MTSERVER_TEST_POSTGRES_URL and MTSERVER_TEST_REDIS_URL must both be set")
	}
	dir, err := os.MkdirTemp("", "gs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	server := buildServer(t, dir)
	game := buildTicTacToe(t, dir)
	hung := buildHungGame(t, dir, game)
	p := startSupervisor(t, server, []string{game, strings.Join(hung.args, " ")},
		envPostgresURL+"="+pgURL,
		envRedisURL+"="+redisURL,
		envStoreSocket+"="+filepath.Join(dir, "store.sock"),
		envHandoverSocket+"="+filepath.Join(dir, "handover.sock"),
		envGames+"=1:tictactoe:spawn:"+game+",3:"+secondName+":spawn:"+hung.command,
	)
	p.waitLog(t, `msg="mtserver started"`, 1)
	tcp := testclient.TCP(startedLine.FindStringSubmatch(p.output(t))[1])
	ada, bob := connectPlayer(t, tcp), connectPlayer(t, tcp)
	cy, dan := connectPlayer(t, tcp), connectPlayer(t, tcp)
	startMatch(t, spawnedGame, ada, bob)
	startMatch(t, secondGame, cy, dan)
	hung.hang(t)

	if err := p.cmd.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	p.waitLog(t, "handing over to the next core", 1)
	// The healthy game detaches at once, while the hung one keeps the
	// freeze waiting.
	p.waitLog(t, "game detached for a handover", 1)
	start := time.Now()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-p.done:
	case <-time.After(freezeBudget - 5*time.Second):
		t.Fatalf("the supervisor still runs %v after SIGTERM\n%s", time.Since(start), p.output(t))
	}
	if p.err != nil {
		t.Fatalf("supervisor: %v\n%s", p.err, p.output(t))
	}
	for _, args := range [][]string{{server}, {game}, hung.args} {
		if got := processesOf(t, args...); len(got) != 0 {
			t.Fatalf("%v left running as %v\n%s", args, got, p.output(t))
		}
	}
	for _, pl := range []*ticTacToePlayer{ada, bob} {
		pl.expectBye()
	}
}
