package urdr_test

import (
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store/postgres"
)

// These tests are of urdr itself, and run on one adapter: the PostgreSQL
// adapter (store/postgres), on PostgreSQL in memory (pgmem). What every
// adapter must do for urdr is package storetest's to check, in each
// adapter's own tests, and what a Signal and Leases must do package
// coordtest's; the crash tests, which check what a process that is
// killed leaves in a database, are the only ones here that run on each
// adapter (crash_test.go).

// components makes the Signal and Leases of each store a test opens:
// both nil for the adapter's own.
type components func() (coord.Signal, coord.Leases)

// own is the adapter's own Signal and Leases.
func own() (coord.Signal, coord.Leases) { return nil, nil }

// options returns the PostgreSQL adapter's options for the components.
func (c components) options() []postgres.Option {
	var opts []postgres.Option
	signal, leases := c()
	if signal != nil {
		opts = append(opts, postgres.WithSignal(signal))
	}
	if leases != nil {
		opts = append(opts, postgres.WithLeases(leases))
	}
	return opts
}
