// Package foundationdb provides a sharded cluster client for FoundationDB.
//
// It requires cgo and the native FoundationDB client.
package foundationdb

import "time"

// Option configures a FoundationDB cluster client.
type Option func(*config)

type config struct {
	outcomeRetention time.Duration
	maxGrantAge      *time.Duration
}

// WithOutcomeRetention sets how long explicit command outcomes remain eligible
// for duplicate replay before expiry and background pruning (0, the default,
// or less keeps them forever). After expiry the same command ID can execute
// again, unless the request was prepared (urdr.CommandClient). An outcome keeps
// the retention that applied when it was recorded. Positive values below 10s
// are raised to 10s to stay safely above clock skew.
// postgres.WithOutcomeRetention has the same meaning.
func WithOutcomeRetention(d time.Duration) Option {
	return func(c *config) { c.outcomeRetention = d }
}

// WithMaxGrantAge bounds how long one delivery grant can be renewed before
// RenewGrant rejects it with Aborted (default 5m; 0 disables the cap;
// negative values are ignored).
func WithMaxGrantAge(d time.Duration) Option {
	return func(c *config) { c.maxGrantAge = &d }
}
