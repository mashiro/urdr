package foundationdb

import (
	"testing"
	"time"
)

// The options build in every build, and the last of each kind wins.
func TestOptions(t *testing.T) {
	var c config
	for _, opt := range []Option{WithOutcomeRetention(time.Hour), WithOutcomeRetention(0), WithMaxGrantAge(time.Minute)} {
		opt(&c)
	}
	if c.outcomeRetention != 0 || c.maxGrantAge == nil || *c.maxGrantAge != time.Minute {
		t.Fatalf("config = %+v", c)
	}
}
