//go:build fdb

package backend_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr/backend"
)

func TestFoundationDBCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	app, closeDB, err := (backend.FoundationDB{}).Open(ctx)
	if err != context.Canceled || app != nil || closeDB != nil {
		t.Fatal("expected cancellation before binding", err)
	}
}
