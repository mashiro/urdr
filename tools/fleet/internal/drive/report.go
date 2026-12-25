package drive

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
)

// Drained is how far the subscriber got after a window.
type Drained struct {
	ObservedMicros              int64 // Actual observation time, including any delay before the first poll.
	Seconds                     float64
	PollSeconds, LastIncomplete float64
	Oldest                      string
	Unconfirmed                 int `json:",omitempty"`
	Blocked                     int
	Ends                        []uint64
	Committed, Acked            uint64
	Complete                    bool
}

// Gate is how a stage's warm-up ended: whether every storage process
// took writes before the limit, and what the last status sample showed.
type Gate struct {
	Settled  bool
	Seconds  float64
	Commands int // Commands actually sent, including failed calls.
	Unsent   int // Skipped slots still reserve their operation IDs.
	// Failed counts the warm-up steps in which a command failed.
	Failed int `json:",omitempty"`
	Last   string
}

// Audit compares the answered commands with the subscriber's receipts.
// Confirmed answers have their receipt and Lost ones do not. Unanswered
// receipts belong to commands that failed for the driver and committed
// all the same. Invalid receipts match no command or differ from its
// answer.
type Audit struct{ Receipts, Confirmed, Unanswered, Lost, Invalid, Redelivered, Unconfirmed, ClaimValues, Conflicts int }

// Measured is one window and the subscriber's catch-up after it.
type Measured struct {
	Start int64 // Unix microseconds
	Window
	Drain *Drained `json:",omitempty"`
}

// Stage is everything the driver reported for one stage.
type Stage struct {
	Name string
	// Failed is why the stage stopped early, if it did.
	Failed string `json:",omitempty"`
	// Seed is the subscriber's catch-up before the stage's load: after
	// seeding a new cluster, or on taking over a reused one.
	Seed    *Drained `json:",omitempty"`
	Gate    *Gate    `json:",omitempty"`
	Windows []Measured
	// Carts counts operation slots that this stage and those before it on the
	// same cluster offered, sent or not.
	Carts int
	// Audit is nil when the subscriber had not caught up.
	Audit *Audit `json:",omitempty"`
}

// Emit writes one result line: a tag, the stage and a JSON document.
func Emit(w io.Writer, tag, stage string, value any) {
	b, _ := json.Marshal(value)
	_, _ = fmt.Fprintln(w, tag, stage, string(b))
}

// Parse collects the result lines of a driver log by stage, in the
// order the stages first appear. Other lines are skipped.
func Parse(log string) ([]Stage, error) {
	var stages []Stage
	index := map[string]int{}
	for _, line := range strings.Split(log, "\n") {
		fields := strings.SplitN(line, " ", 3)
		if len(fields) != 3 {
			continue
		}
		var into any
		var after func(*Stage)
		switch fields[0] {
		case "SEED":
			v := new(Drained)
			into, after = v, func(s *Stage) { s.Seed = v }
		case "GATE":
			v := new(Gate)
			into, after = v, func(s *Stage) { s.Gate = v }
		case "WINDOW":
			v := new(Measured)
			into, after = v, func(s *Stage) { s.Windows = append(s.Windows, *v) }
		case "DRAIN":
			v := new(struct {
				Target int
				Drained
			})
			into, after = v, func(s *Stage) {
				// The warm-up's drain has no window.
				if n := len(s.Windows); n > 0 && s.Windows[n-1].Target == v.Target {
					s.Windows[n-1].Drain = &v.Drained
				}
			}
		case "FAILED":
			v := new(string)
			into, after = v, func(s *Stage) { s.Failed = *v }
		case "NEXT":
			v := new(int)
			into, after = v, func(s *Stage) { s.Carts = *v }
		case "AUDIT":
			if fields[2] == `"unconfirmed"` {
				continue
			}
			v := new(Audit)
			into, after = v, func(s *Stage) { s.Audit = v }
		default:
			continue
		}
		if err := json.Unmarshal([]byte(fields[2]), into); err != nil {
			return nil, fmt.Errorf("%s: %w", line, err)
		}
		i, seen := index[fields[1]]
		if !seen {
			i = len(stages)
			index[fields[1]] = i
			stages = append(stages, Stage{Name: fields[1]})
		}
		after(&stages[i])
	}
	return stages, nil
}

// Complete reports what a stage lacks to count as measured at the rates.
func (s Stage) Complete(rates []int) error {
	if s.Failed != "" {
		return fmt.Errorf("stage %s failed: %s", s.Name, s.Failed)
	}
	if len(s.Windows) != len(rates) || s.Carts == 0 {
		return fmt.Errorf("stage %s measured %d of %d windows", s.Name, len(s.Windows), len(rates))
	}
	for i, w := range s.Windows {
		if w.Target != rates[i] || w.Drain == nil {
			return fmt.Errorf("stage %s measured %d in place of %d", s.Name, w.Target, rates[i])
		}
		if w.Failed != 0 {
			return fmt.Errorf("stage %s at %d: %d commands failed", s.Name, w.Target, w.Failed)
		}
	}
	return nil
}
