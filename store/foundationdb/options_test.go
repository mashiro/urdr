package foundationdb

import (
	"testing"
	"time"
)

// The options build in every build, and the last one wins.
func TestOptions(t *testing.T) {
	var c config
	for _, opt := range []Option{WithOutcomeRetention(time.Hour), WithOutcomeRetention(0)} {
		opt(&c)
	}
	if c.outcomeRetention != 0 {
		t.Fatalf("config = %+v", c)
	}
}
