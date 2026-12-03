// Command arenaload runs a load test against a server running the arena
// example and prints how well it keeps the tick rate:
//
//	arenaload -addr 127.0.0.1:7300 -game 1 -players 200 -room-size 20 -duration 30s -pids 1234,1240
//
// -pids names the processes whose CPU time to count, such as the core and
// the arena's game process; it reads /proc, so it works on Linux only.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/goforgames/gopherserver/examples/arena/load"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	var cfg load.Config
	flag.StringVar(&cfg.Addr, "addr", "127.0.0.1:7300", "the server's TCP address; datagrams go to the same host")
	flag.Uint64Var(&cfg.Game, "game", 1, "the arena game's ID")
	flag.IntVar(&cfg.Players, "players", 200, "simulated players")
	flag.IntVar(&cfg.RoomSize, "room-size", 20, "players per room")
	flag.DurationVar(&cfg.Duration, "duration", 30*time.Second, "how long to measure")
	flag.Float64Var(&cfg.InputRate, "input-rate", 20, "moves each player sends per second")
	pids := flag.String("pids", "", "comma-separated process IDs whose CPU time to count")
	flag.Parse()
	for p := range strings.SplitSeq(*pids, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		pid, err := strconv.Atoi(p)
		if err != nil {
			return fmt.Errorf("-pids: %w", err)
		}
		cfg.PIDs = append(cfg.PIDs, pid)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	r, err := load.Run(ctx, cfg)
	if err != nil {
		return err
	}
	return r.Write(os.Stdout)
}
