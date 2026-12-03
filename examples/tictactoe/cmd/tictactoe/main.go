//go:build !wasip1

// Command tictactoe runs the tic-tac-toe example as a game process. The
// server starts it, or attaches to it, through GOPHERSERVER_GAME_SOCKET.
//
// The flag -name sets the name the game declares, so one build can run as
// several games; it defaults to tictactoe. The flag -version sets the game
// version it declares, which defaults to 1.0.0.
//
// The same command builds as a WASM module, which the server runs one
// instance per room:
//
//	GOOS=wasip1 GOARCH=wasm go build -buildmode=c-shared -o tictactoe.wasm .
//
// The module declares the name the server gives it in
// GOPHERSERVER_GAME_NAME, or tictactoe.
package main

import (
	"flag"
	"log"

	"github.com/goforgames/gopherserver/examples/tictactoe"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

func main() {
	name := flag.String("name", "", "the name the game declares; empty means tictactoe")
	version := flag.String("version", "", "the game version it declares; empty means 1.0.0")
	flag.Parse()
	if err := sdk.Run(&tictactoe.Game{Name: *name, Version: *version}); err != nil {
		log.Fatal(err)
	}
}
