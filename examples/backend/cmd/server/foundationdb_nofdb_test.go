//go:build !fdb

package main

import (
	"errors"
	"testing"

	"github.com/mashiro/urdr/run"
)

func TestRunFoundationDBNeedsTag(t *testing.T) {
	t.Setenv("DATABASE_URL", "fdb://tasks?source=tasks&shards=2")
	if err := run.Run(t.Context(), config()); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("run = %v, want errors.ErrUnsupported", err)
	}
}
