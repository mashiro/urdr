//go:build !fdb

package main

import (
	"errors"
	"testing"
)

func TestRunFoundationDBNeedsTag(t *testing.T) {
	t.Setenv("URDR_BACKEND", "foundationdb")
	t.Setenv("USERS", "alice:alice-token")
	if err := run(t.Context()); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("run = %v, want errors.ErrUnsupported", err)
	}
}
