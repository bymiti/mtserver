// Command tictactoe runs the tic-tac-toe example as a game process. The
// server starts it, or attaches to it, through GOPHERSERVER_GAME_SOCKET.
package main

import (
	"log"

	"github.com/goforgames/gopherserver/examples/tictactoe"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

func main() {
	if err := sdk.Run(&tictactoe.Game{}); err != nil {
		log.Fatal(err)
	}
}
