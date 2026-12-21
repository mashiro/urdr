package run_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr/run/foundationdb"
)

func TestFoundationDBCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cell, err := foundationdb.Open(ctx, "fdb://work?source=work&shards=2", []string{"task"})
	if err != context.Canceled || cell != nil {
		t.Fatal("expected cancellation before binding", err)
	}
}
