// Command tictactoe runs the tic-tac-toe example as a game process. The
// server starts it, or attaches to it, through GOPHERSERVER_GAME_SOCKET.
//
// The flag -name sets the name the game declares, so one build can run as
// several games; it defaults to tictactoe.
package main

import (
	"flag"
	"log"

	"github.com/goforgames/gopherserver/examples/tictactoe"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

func main() {
	name := flag.String("name", "", "the name the game declares; empty means tictactoe")
	flag.Parse()
	if err := sdk.Run(&tictactoe.Game{Name: *name}); err != nil {
		log.Fatal(err)
	}
}
