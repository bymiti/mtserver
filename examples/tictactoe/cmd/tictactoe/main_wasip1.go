// Command tictactoe, built as a WASM module, runs the tic-tac-toe example
// one instance per room; main.go has the game process.
package main

import (
	"os"

	"github.com/goforgames/gopherserver/examples/tictactoe"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

// A WASM module is a reactor: main does not run, and init hands the game
// to the SDK.
func init() {
	sdk.Register(&tictactoe.Game{Name: os.Getenv("GOPHERSERVER_GAME_NAME")})
}

func main() {}
