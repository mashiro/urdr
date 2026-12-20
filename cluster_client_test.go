package urdr

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/store"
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
		a := New(nil, func(a *App) { a.remote = &remoteClient{types: []string{"cart"}} })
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

type batchPullClient struct {
	urdrv1connect.ClusterServiceClient
	acks []string
}

func (*batchPullClient) Pull(context.Context, *v1.PullRequest) (*v1.PullResponse, error) {
	return v1.PullResponse_builder{
		GrantId: "grant",
		Records: []*v1.ClusterRecord{
			v1.ClusterRecord_builder{StreamType: "cart", Position: store.ScopePosition("src", "2:1")}.Build(),
			v1.ClusterRecord_builder{StreamType: "cart", Position: store.ScopePosition("src", "2:2")}.Build(),
		},
	}.Build(), nil
}

func (c *batchPullClient) Ack(_ context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	c.acks = append(c.acks, req.GetGrantId())
	return v1.AckResponse_builder{}.Build(), nil
}

func TestRemoteBatchRetry(t *testing.T) {
	t.Parallel()
	app := New(nil, func(a *App) { a.remote = &remoteClient{types: []string{"cart"}} })
	client := new(batchPullClient)
	app.remote.ClusterServiceClient = client
	r := NewReactor(app, "batch")
	var count int
	var failure error
	r.batch = func(_ context.Context, _ store.Store, records []store.Record, _ []store.Step) (int, func(context.Context, store.Writer) error, error) {
		if len(records) != 2 || records[0].Seq != 1 || records[1].Seq != 2 {
			t.Fatalf("unexpected records: %+v", records)
		}
		return count, nil, failure
	}
	for _, count = range []int{1, 3} {
		err := r.pull(t.Context())
		if err == nil || err.Error() != "urdr: remote batch observer did not consume all records" || !errors.Is(r.Err(), err) {
			t.Fatalf("count %d: pull = %v, reactor = %v", count, err, r.Err())
		}
	}
	failure = errors.New("handler failed")
	if err := r.pull(t.Context()); err != failure || !errors.Is(r.Err(), failure) || len(client.acks) != 0 {
		t.Fatalf("pull = %v, reactor = %v, acks = %v", err, r.Err(), client.acks)
	}
	count, failure = 2, nil
	if err := r.pull(t.Context()); err != nil || r.Err() != nil || len(client.acks) != 1 || client.acks[0] != "grant" {
		t.Fatalf("retry = %v, reactor = %v, acks = %v", err, r.Err(), client.acks)
	}
	// A relay takes priority over an observer and skips unregistered streams.
	r.relay = &Relay{r: r}
	failure = errors.New("unexpected observer")
	if err := r.pull(t.Context()); err != nil || len(client.acks) != 2 {
		t.Fatalf("relay = %v, acks = %v", err, client.acks)
	}
}
