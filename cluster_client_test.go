package urdr

import (
	"context"
	"testing"
	"testing/synctest"

	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type blockedPulls struct {
	urdrv1connect.ClusterServiceClient
	entered chan string
}

func (b blockedPulls) Pull(ctx context.Context, req *v1.PullRequest) (*v1.PullResponse, error) {
	b.entered <- req.GetSubscriber()
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRemoteWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := Connect("http://unused", nil)
		entered := make(chan string, 16)
		a.remote.ClusterServiceClient = blockedPulls{entered: entered}
		first := NewReactor(a, "first")
		second := NewReactor(a, "second", WithWorkers(2))
		skipped := NewReactor(a, "skipped")
		for _, r := range []*Reactor{first, second, skipped} {
			r.handlers["cart"] = nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan struct{})
		go func() { defer close(done); a.Run(ctx, Only(first, second)) }()
		synctest.Wait()
		counts := map[string]int{}
		for len(entered) > 0 {
			counts[<-entered]++
		}
		if len(counts) != 2 || counts["first"] != 1 || counts["second"] != 2 {
			t.Errorf("concurrent pulls = %v", counts)
		}
		cancel()
		<-done
	})
}
