// Package fdbprobe defines the FoundationDB diagnostics used by Fleet.
package fdbprobe

import (
	"context"

	"github.com/mashiro/urdr/store"
)

// Sample identifies a committed command and one event for placement checks.
type Sample struct {
	Ref                 store.StreamRef
	CommandID, Position string
}

// Inspector checks event counts and data placement during a load test.
type Inspector interface {
	Progress(string) (uint64, uint64, error)
	Audit(context.Context) error
	Placement(context.Context, string, []Sample) (int, map[string]map[string]int, error)
}
