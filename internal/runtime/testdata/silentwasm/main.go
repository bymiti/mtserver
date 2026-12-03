//go:build wasip1

// Command silentwasm is a WASM game module for the runtime's tests that
// breaks the contract on request: it answers every request with null,
// except a player's request "ignore", which it leaves unanswered. It speaks to the host
// imports directly, without the SDK, which always answers.
package main

import (
	"os"
	"unsafe"

	"github.com/goforgames/gopherserver/internal/contract"
	"github.com/goforgames/gopherserver/internal/protocol"
)

//go:wasmimport gopher recv
func hostRecv(ptr unsafe.Pointer)

//go:wasmimport gopher send
func hostSend(ptr unsafe.Pointer, size uint32) uint32

// The server calls gopherEvent through its export, which the unused
// linter does not count as a use.
var _ = gopherEvent

// lastID is the ID of the last message the module sent.
var lastID uint64

//go:wasmexport gopher_event
func gopherEvent(size uint32) {
	buf := make([]byte, size)
	hostRecv(unsafe.Pointer(&buf[0]))
	m, err := protocol.Unmarshal(buf)
	if err != nil {
		panic(err)
	}
	if m.Kind != protocol.KindRequest {
		return
	}
	if args, _ := m.Body.(map[string]any); m.Name == contract.PlayerMessage && args["name"] == "ignore" {
		return
	}
	var body any
	if m.Name == contract.Describe {
		body = map[string]any{
			"version": contract.Version, "name": os.Getenv(contract.EnvGameName),
			"game_version": "0.1.0", "state_version": uint64(1),
		}
	}
	lastID++
	reply := protocol.Message{Kind: protocol.KindReply, ID: lastID, ReplyTo: m.ID, Target: m.Target, Body: body}
	out, err := reply.Marshal()
	if err != nil {
		panic(err)
	}
	hostSend(unsafe.Pointer(unsafe.SliceData(out)), uint32(len(out)))
}

func main() {}
