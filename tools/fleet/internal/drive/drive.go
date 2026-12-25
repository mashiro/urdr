// Package drive holds what the FoundationDB load driver decides without
// a database: which carts to create, when to send each command, and how
// a window of them is summarized.
package drive

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Space is how many distinct carts one cluster can be given.
const Space = 1 << 26

// The multipliers are inverses modulo Space.
const scatter, gather = 10368889, 45318857

// ID names the i-th cart. Successive carts are far apart in key order,
// so every cohort spreads over the same key ranges as the seed.
func ID(i int) string { return fmt.Sprintf("cart%08d", i*scatter%Space) }

// Index returns the i that ID turned into id, or -1.
func Index(id string) int {
	digits, ok := strings.CutPrefix(id, "cart")
	n, err := strconv.Atoi(digits)
	if !ok || len(digits) != 8 || err != nil || n < 0 || n >= Space {
		return -1
	}
	return n * gather % Space
}

// Arrival is when the i-th command of a window is due at a rate per second.
func Arrival(i, rate int) time.Duration {
	return time.Duration(i) * time.Second / time.Duration(rate)
}

// Destination picks the App for the i-th command.
func Destination(i, apps int) int { return i % apps }

// Slot is one scheduled command. The times are offsets from the
// window's start: when it was due, sent and answered.
type Slot struct {
	Due, Sent, Done                        time.Duration
	ID, CommandID, Position, Err, Response string
	Version                                uint64
	Skip                                   bool // the window ended before a lane was free
}

// Window summarizes the commands scheduled in one window. Latencies are
// microseconds. Total runs from the scheduled time to the answer; Wait
// is the part before sending, which grows when every lane is busy, and
// Serve is the part after.
type Window struct {
	Conflicts                                         int `json:",omitempty"`
	Target                                            int
	Offered, Sent, Unsent, OK, InWindow, Late, Failed int
	PerSecond                                         float64
	TotalP50, TotalP95, TotalP99                      int64
	WaitP95, WaitP99                                  int64
	ServeP50, ServeP95, ServeP99                      int64
}

func quantile(sorted []time.Duration, p int) int64 {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[(p*len(sorted)-1)/100].Microseconds()
}

// Summarize counts the commands answered within the window and the
// latencies of all that succeeded, whenever they were answered.
func Summarize(slots []Slot, target int, window time.Duration) Window {
	w := Window{Target: target, Offered: len(slots)}
	var total, wait, serve []time.Duration
	for _, s := range slots {
		if s.Skip {
			w.Unsent++
			continue
		}
		w.Sent++
		wait = append(wait, s.Sent-s.Due)
		if s.Response == "conflict" && strings.HasPrefix(s.ID, "bid-") {
			w.Conflicts++
			continue
		}
		if s.Err != "" || s.Position == "" {
			w.Failed++
			continue
		}
		w.OK++
		if s.Done < window {
			w.InWindow++
		} else {
			w.Late++
		}
		total = append(total, s.Done-s.Due)
		serve = append(serve, s.Done-s.Sent)
	}
	slices.Sort(total)
	slices.Sort(wait)
	slices.Sort(serve)
	if window > 0 {
		w.PerSecond = float64(w.InWindow) / window.Seconds()
	}
	w.TotalP50, w.TotalP95, w.TotalP99 = quantile(total, 50), quantile(total, 95), quantile(total, 99)
	w.WaitP95, w.WaitP99 = quantile(wait, 95), quantile(wait, 99)
	w.ServeP50, w.ServeP95, w.ServeP99 = quantile(serve, 50), quantile(serve, 95), quantile(serve, 99)
	return w
}
