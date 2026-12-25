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
	tokenLifetime    time.Duration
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

// WithTokenLifetime sets how long after its commit the token of a command
// answers whether a subscriber passed it (default 24 hours). Later the token is
// refused, also when the subscriber passed. This does not change how long the
// outcome is kept (WithOutcomeRetention), and a command sent again returns its
// first token without extending it. It panics unless d is positive.
// postgres.WithTokenLifetime has the same meaning.
func WithTokenLifetime(d time.Duration) Option {
	if d <= 0 {
		panic("foundationdb: the token lifetime must be positive")
	}
	return func(c *config) { c.tokenLifetime = d }
}
