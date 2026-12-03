package arena

import (
	"slices"
	"time"
)

// maxSamples bounds the tick samples a room keeps for percentiles: the
// most recent ones, about three and a half minutes at 20 ticks a second.
const maxSamples = 4096

// ring keeps the most recent maxSamples durations.
type ring struct {
	s    []time.Duration
	next int
}

func (r *ring) add(d time.Duration) {
	if len(r.s) < maxSamples {
		r.s = append(r.s, d)
		return
	}
	r.s[r.next] = d
	r.next = (r.next + 1) % maxSamples
}

// sorted returns the samples in ascending order.
func (r *ring) sorted() []time.Duration {
	out := slices.Clone(r.s)
	slices.Sort(out)
	return out
}

// tickStats measures a room's ticks.
type tickStats struct {
	ticks     uint64
	first     time.Time // start of the first tick
	lastStart time.Time // start of the latest tick
	handleSum time.Duration
	handleMax time.Duration
	handle    ring // time taken to handle each tick
	interval  ring // time between the starts of consecutive ticks
}

// record adds one tick that started at start and took took to handle.
func (s *tickStats) record(start time.Time, took time.Duration) {
	s.ticks++
	s.handleSum += took
	s.handleMax = max(s.handleMax, took)
	s.handle.add(took)
	if s.ticks == 1 {
		s.first = start
	} else {
		s.interval.add(start.Sub(s.lastStart))
	}
	s.lastStart = start
}

// report answers the stats request; tick is the room's tick interval.
func (s *tickStats) report(tick time.Duration) map[string]any {
	iv := s.interval.sorted()
	var late uint64
	for _, d := range iv {
		if d > tick+tick/2 {
			late++
		}
	}
	var mean float64
	if s.ticks > 0 {
		mean = micros(s.handleSum) / float64(s.ticks)
	}
	h := s.handle.sorted()
	return map[string]any{
		"ticks":      s.ticks,
		"tick_ms":    millis(tick),
		"elapsed_ms": millis(s.lastStart.Sub(s.first)),
		"late":       late,
		"handle_us": map[string]any{
			"mean": mean, "p50": micros(percentile(h, 50)), "p99": micros(percentile(h, 99)),
			"max": micros(s.handleMax),
		},
		"interval_ms": map[string]any{
			"p50": millis(percentile(iv, 50)), "p99": millis(percentile(iv, 99)), "max": millis(percentile(iv, 100)),
		},
	}
}

// percentile returns the p-th percentile of sorted, by nearest rank, or 0
// when it is empty.
func percentile(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := (len(sorted)*p + 99) / 100
	return sorted[max(i-1, 0)]
}

func micros(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }
func millis(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
