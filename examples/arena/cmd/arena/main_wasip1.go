// Command arena, built as a WASM module, runs the arena example one
// instance per room; main.go has the game process.
package main

import (
	"os"

	"github.com/bymiti/mtserver/examples/arena"
	sdk "github.com/bymiti/mtserver/sdk/go"
)

// A WASM module is a reactor: main does not run, and init hands the game
// to the SDK.
func init() {
	sdk.Register(&arena.Game{Name: os.Getenv("MTSERVER_GAME_NAME")})
}

func main() {}
