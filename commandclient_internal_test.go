package urdr

import (
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
)

// A command that no server can decide yet is sent less and less often. A server
// without the service soon has one beside it that has it, so the pauses stay short.
func TestPausesUntilAServerServesTheCommand(t *testing.T) {
	for name, c := range map[string]struct {
		err             error
		longest, within time.Duration
	}{
		"no service":       {connect.Errorf(connect.CodeUnimplemented, "no service"), servedMaxPause, servedWithin},
		"an unknown event": {cellatomic.WithReason(connect.Errorf(connect.CodeUnavailable, "unknown"), cellatomic.EventUnknownReason), knownMaxPause, knownWithin},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start, last, longest := time.Now(), time.Now(), time.Duration(0)
				_, err := served(t.Context(), false, func() (int, error) {
					longest, last = max(longest, time.Since(last)), time.Now()
					return 0, c.err
				})
				if err != c.err {
					t.Errorf("err = %v; want %v", err, c.err)
				}
				if took := time.Since(start); took > c.within || took < c.within-c.longest {
					t.Errorf("gave up after %s; want %s", took, c.within)
				}
				if longest > c.longest || longest < c.longest*3/4 {
					t.Errorf("the longest pause is %s; want %s", longest, c.longest)
				}
			})
		})
	}
}
