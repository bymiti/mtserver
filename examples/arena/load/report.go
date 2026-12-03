package load

import (
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Report is the outcome of a load run.
type Report struct {
	Players, Rooms int
	Elapsed        time.Duration // measured time
	InputRate      float64       // moves each player sent per second, as configured
	TickMS         float64       // the game's tick interval

	// From the rooms' own statistics.
	Ticks        uint64  // ticks handled, all rooms together
	TickRate     float64 // ticks per second per room, averaged over the rooms
	Late         uint64  // intervals more than half a tick late, all rooms together
	HandleMeanUS float64 // mean time to handle a tick, all rooms together
	HandleP50US  float64 // median of the rooms' medians
	HandleP99US  float64 // highest room 99th percentile
	HandleMaxUS  float64 // longest tick
	IntervalP50  float64 // median of the rooms' median intervals, ms
	IntervalP99  float64 // highest room 99th percentile interval, ms
	IntervalMax  float64 // longest interval, ms

	// Seen by the players.
	Moves      uint64  // moves sent
	States     uint64  // states received, in datagrams or over the connection
	StatesUDP  uint64  // states received in datagrams
	Delivery   float64 // share of each player's ticks whose state arrived, all players together
	GapP50     float64 // time between state datagrams at a player, ms
	GapP99     float64
	GapMax     float64
	Errors     uint64 // error messages the server sent
	CPUKnown   bool
	CPU        time.Duration   // CPU time of Config.PIDs over the measured time
	CPUByPID   []time.Duration // the same per process, in Config.PIDs order
	PIDs       []int
	CPUPerTick float64 // CPU microseconds per room tick
}

func newReport(cfg Config, players []*player, rooms int, elapsed time.Duration, stats []map[string]any,
	cpuByPID []time.Duration,
) Report {
	r := Report{Players: len(players), Rooms: rooms, Elapsed: elapsed, InputRate: cfg.InputRate,
		CPUKnown: len(cfg.PIDs) > 0, CPUByPID: cpuByPID, PIDs: cfg.PIDs}
	for _, d := range cpuByPID {
		r.CPU += d
	}
	var p50s, ip50s []float64
	var handleSum, rateSum float64
	for _, s := range stats {
		ticks, _ := s["ticks"].(uint64)
		late, _ := s["late"].(uint64)
		elapsedMS, _ := s["elapsed_ms"].(float64)
		r.TickMS, _ = s["tick_ms"].(float64)
		h, _ := s["handle_us"].(map[string]any)
		iv, _ := s["interval_ms"].(map[string]any)
		r.Ticks += ticks
		r.Late += late
		if ticks > 1 && elapsedMS > 0 {
			rateSum += float64(ticks-1) / (elapsedMS / 1000)
		}
		mean, _ := h["mean"].(float64)
		handleSum += mean * float64(ticks)
		p50s = append(p50s, num(h["p50"]))
		r.HandleP99US = max(r.HandleP99US, num(h["p99"]))
		r.HandleMaxUS = max(r.HandleMaxUS, num(h["max"]))
		ip50s = append(ip50s, num(iv["p50"]))
		r.IntervalP99 = max(r.IntervalP99, num(iv["p99"]))
		r.IntervalMax = max(r.IntervalMax, num(iv["max"]))
	}
	if len(stats) > 0 {
		r.TickRate = rateSum / float64(len(stats))
	}
	if r.Ticks > 0 {
		r.HandleMeanUS = handleSum / float64(r.Ticks)
		r.CPUPerTick = float64(r.CPU.Microseconds()) / float64(r.Ticks)
	}
	r.HandleP50US = median(p50s)
	r.IntervalP50 = median(ip50s)

	var gaps []time.Duration
	var expected uint64
	for _, p := range players {
		r.Moves += p.moves
		r.Errors += p.errors
		r.StatesUDP += p.udp.states
		states := p.udp.states + p.tcp.states
		r.States += states
		gaps = append(append(gaps, p.udp.gaps...), p.tcp.gaps...)
		switch {
		case states > 0:
			lo, hi := p.udp.minTick, max(p.udp.maxTick, p.tcp.maxTick)
			if lo == 0 || (p.tcp.minTick != 0 && p.tcp.minTick < lo) {
				lo = p.tcp.minTick
			}
			expected += hi - lo + 1
		case r.TickMS > 0:
			expected += uint64(float64(elapsed.Milliseconds()) / r.TickMS)
		}
	}
	if expected > 0 {
		r.Delivery = float64(r.States) / float64(expected)
	}
	slices.Sort(gaps)
	r.GapP50, r.GapP99, r.GapMax = ms(pct(gaps, 50)), ms(pct(gaps, 99)), ms(pct(gaps, 100))
	return r
}

// Write prints the report.
func (r Report) Write(w io.Writer) error {
	var b []byte
	rate := 0.0
	if r.TickMS > 0 {
		rate = 1000 / r.TickMS
	}
	b = fmt.Appendf(b, "players %d in %d rooms, %.1f s measured, moves %.0f/s per player\n",
		r.Players, r.Rooms, r.Elapsed.Seconds(), r.InputRate)
	b = fmt.Appendf(b, "tick rate      %.2f Hz per room (target %.2f Hz), %d ticks, %d late\n",
		r.TickRate, rate, r.Ticks, r.Late)
	b = fmt.Appendf(b, "tick interval  p50 %.2f ms, p99 %.2f ms, max %.2f ms\n", r.IntervalP50, r.IntervalP99, r.IntervalMax)
	b = fmt.Appendf(b, "tick handling  mean %.0f us, p50 %.0f us, p99 %.0f us, max %.0f us\n",
		r.HandleMeanUS, r.HandleP50US, r.HandleP99US, r.HandleMaxUS)
	b = fmt.Appendf(b, "state delivery %.2f%% (%d states, %d in datagrams), gap p50 %.2f ms, p99 %.2f ms, max %.2f ms\n",
		100*r.Delivery, r.States, r.StatesUDP, r.GapP50, r.GapP99, r.GapMax)
	b = fmt.Appendf(b, "moves sent     %d, server errors %d\n", r.Moves, r.Errors)
	if r.CPUKnown {
		b = fmt.Appendf(b, "cpu            %.2f s (%.0f%% of one core), %.0f us per room tick\n",
			r.CPU.Seconds(), 100*r.CPU.Seconds()/r.Elapsed.Seconds(), r.CPUPerTick)
		for i, d := range r.CPUByPID {
			b = fmt.Appendf(b, "  pid %-8d %.2f s, %.0f us per room tick\n",
				r.PIDs[i], d.Seconds(), float64(d.Microseconds())/float64(max(r.Ticks, 1)))
		}
	}
	_, err := w.Write(b)
	return err
}

func num(v any) float64 {
	f, _ := v.(float64)
	return f
}

func median(fs []float64) float64 {
	if len(fs) == 0 {
		return 0
	}
	s := slices.Clone(fs)
	slices.Sort(s)
	return s[len(s)/2]
}

func pct(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := (len(sorted)*p + 99) / 100
	return sorted[max(i-1, 0)]
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// clockTicks is the kernel's USER_HZ, the unit of CPU times in /proc on
// Linux, which is 100 on every common architecture.
const clockTicks = 100

// cpuTime returns the user and system CPU time each process has used.
func cpuTime(pids []int) ([]time.Duration, error) {
	out := make([]time.Duration, len(pids))
	for i, pid := range pids {
		b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
		if err != nil {
			return nil, fmt.Errorf("load: cpu time of %d: %w", pid, err)
		}
		// The command name, in parentheses, may hold spaces; the fields
		// counted below start after it.
		s := string(b)
		fields := strings.Fields(s[strings.LastIndexByte(s, ')')+1:])
		if len(fields) < 13 {
			return nil, fmt.Errorf("load: cpu time of %d: short stat", pid)
		}
		for _, f := range fields[11:13] { // utime and stime
			n, err := strconv.ParseUint(f, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("load: cpu time of %d: %w", pid, err)
			}
			out[i] += time.Duration(n) * time.Second / clockTicks
		}
	}
	return out, nil
}
