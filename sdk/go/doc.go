// Package sdk is the Go SDK for writing gopherserver games. It is a thin
// layer over the game contract (docs/game-contract.md): it turns the
// server's events into calls on a Game and its RoomHandlers, and offers
// the host calls (send, broadcast, store access, timers, logging and
// closing a room) as methods of Room and Store.
//
// Run serves a game as a game process: the process listens on its own Unix
// socket, the server connects to it, and one process hosts many rooms.
//
//	func main() {
//		if err := sdk.Run(myGame{}); err != nil {
//			log.Fatal(err)
//		}
//	}
//
// The same game builds as a WASM module, a WASI reactor that the server
// runs one instance of per room, with GOOS=wasip1 GOARCH=wasm go build
// -buildmode=c-shared. Its main does not run; Register, in WASM builds
// only, hands the game to the SDK from an init function:
//
//	func init() { sdk.Register(myGame{}) }
//
//	func main() {}
package sdk
