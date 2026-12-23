package runtime

import (
	"slices"
	"testing"

	"github.com/bymiti/mtserver/internal/bus"
	"github.com/bymiti/mtserver/internal/contract"
)

// TestSpawnedGameEnvironment starts a game process and reads the names of
// the variables it got: the core's own settings are not among them, and
// everything else the operator set is, with what the core adds.
func TestSpawnedGameEnvironment(t *testing.T) {
	hidden := []string{
		"MTSERVER_POSTGRES_URL", "MTSERVER_REDIS_URL", "MTSERVER_ADMIN_TOKEN", "MTSERVER_ADMIN_ADDR",
		"MTSERVER_HANDOVER_SOCKET", "MTSERVER_TAKE_OVER", "MTSERVER_CORE_COMMAND",
	}
	for _, name := range hidden {
		t.Setenv(name, "core only")
	}
	passed := []string{"MTSERVER_LOG_LEVEL", "MTSERVER_POSTGRES_URL_OF_THE_GAME", "GAME_SETTING", "GAME_EMPTY"}
	for _, name := range passed {
		t.Setenv(name, "for the game")
	}
	t.Setenv("GAME_EMPTY", "")

	dir := socketDir(t)
	plain, given := spawnSpec(dir, 1, "plain", 0), spawnSpec(dir, 2, "given", 0)
	// A variable the spec itself gives the game stays, whatever its name.
	given.Env = append(given.Env, "MTSERVER_REDIS_URL=of the game")
	e := startRuntimeWith(t, func(c *Config) { c.StoreSocket = dir + "/store.sock" }, plain, given)
	ada := e.player(t, "ada")
	names := func(game uint64) []any {
		t.Helper()
		got, _ := wantReply(t, ada.request(bus.Room(ada.createRoom(game, nil)), "env", nil)).([]any)
		return got
	}

	got := names(1)
	for _, name := range hidden {
		if slices.Contains(got, any(name)) {
			t.Errorf("the game got %s", name)
		}
	}
	for _, name := range append(passed, "PATH", contract.EnvGameSocket, contract.EnvStoreSocket, contract.EnvGameName) {
		if !slices.Contains(got, any(name)) {
			t.Errorf("the game did not get %s", name)
		}
	}
	if !slices.Contains(names(2), any("MTSERVER_REDIS_URL")) {
		t.Error("the game did not get a variable of its own spec")
	}
}
