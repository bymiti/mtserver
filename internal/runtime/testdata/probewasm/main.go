//go:build wasip1

// Command probewasm is the probe game as a WASM module, for the runtime's
// tests. It reads its name and tick from its environment.
package main

import (
	"os"
	"strconv"
	"time"

	"github.com/goforgames/gopherserver/internal/runtime/internal/probe"
	sdk "github.com/goforgames/gopherserver/sdk/go"
)

func init() {
	tick, _ := strconv.Atoi(os.Getenv(probe.EnvTick))
	sdk.Register(&probe.Game{Name: os.Getenv(probe.EnvName), Tick: time.Duration(tick) * time.Millisecond})
}

func main() {}
