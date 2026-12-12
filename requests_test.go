package urdr

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/store"
)

func TestBackgroundRequestDispatch(t *testing.T) {
	t.Parallel()
	key := store.EventKey{Shard: 2, Seq: 7}
	var rebuilt, retried int
	work := backgroundWork(func(context.Context) error {
		rebuilt++
		return nil
	}, func(_ context.Context, got store.EventKey) error {
		retried++
		if got != key {
			t.Errorf("retry key = %v, want %v", got, key)
		}
		return store.ErrNotSkipped
	})
	for _, kind := range []store.RequestKind{store.RequestRebuild, store.RequestRetry} {
		if err := work(t.Context(), store.Request{Kind: kind, Key: key}); err != nil {
			t.Fatalf("%v: %v", kind, err)
		}
	}
	if err := work(t.Context(), store.Request{Kind: store.RequestPause}); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("pause = %v, want failed precondition", err)
	}
	if rebuilt != 1 || retried != 1 {
		t.Errorf("rebuilds = %d, retries = %d, want one each", rebuilt, retried)
	}
}
