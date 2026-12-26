package urdr

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/store"
)

type blockedPulls struct {
	Cell
	entered chan string
}

func (blockedPulls) StartSubscriber(context.Context, *v1.StartSubscriberRequest) (*v1.StartSubscriberResponse, error) {
	return &v1.StartSubscriberResponse{}, nil
}

func (blockedPulls) GetState(context.Context, *v1.GetStateRequest) (*v1.GetStateResponse, error) {
	return nil, context.Canceled
}

func (blockedPulls) ReadEmission(context.Context, *v1.ReadEmissionRequest) (*v1.ReadEmissionResponse, error) {
	return &v1.ReadEmissionResponse{}, nil
}

func (blockedPulls) RecordProcess(context.Context, *v1.RecordProcessRequest) (*v1.RecordProcessResponse, error) {
	return &v1.RecordProcessResponse{}, nil
}

func (blockedPulls) ListProcesses(context.Context, *v1.ListProcessesRequest) (*v1.ListProcessesResponse, error) {
	return &v1.ListProcessesResponse{}, nil
}

func (blockedPulls) Shards() int { return 0 }
func (blockedPulls) ApplyState(context.Context, *v1.ApplyStateRequest) (*v1.ApplyStateResponse, error) {
	return &v1.ApplyStateResponse{}, nil
}

func (blockedPulls) PositionInfo() *v1.PositionInfo { return nil }
func (blockedPulls) Epoch() string                  { return "epoch" }

func (b blockedPulls) PullDelivery(ctx context.Context, req *v1.PullDeliveryRequest) (*v1.PullDeliveryResponse, error) {
	b.entered <- req.GetSubscriber()
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestRemoteWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan string, 16)
		a := New(blockedPulls{entered: entered})
		first := newReactor(a, "first")
		second := newReactor(a, "second", WithWorkers(2))
		skipped := newReactor(a, "skipped")
		for _, r := range []*reactor{first, second, skipped} {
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
	Cell
	acks []string
}

func (*batchPullClient) PositionInfo() *v1.PositionInfo { return nil }
func (*batchPullClient) Epoch() string                  { return "epoch" }

func (*batchPullClient) PullDelivery(context.Context, *v1.PullDeliveryRequest) (*v1.PullDeliveryResponse, error) {
	return v1.PullDeliveryResponse_builder{Grant: v1.PullResponse_builder{
		GrantId: "grant",
		Records: []*v1.ClusterRecord{
			v1.ClusterRecord_builder{StreamType: "cart", Position: store.Position{Source: "src", Epoch: "e", Shard: 2, Key: "a"}.String()}.Build(),
			v1.ClusterRecord_builder{StreamType: "cart", Position: store.Position{Source: "src", Epoch: "e", Shard: 2, Key: "ab"}.String()}.Build(),
		},
	}.Build()}.Build(), nil
}

func (c *batchPullClient) Ack(_ context.Context, req *v1.AckRequest) (*v1.AckResponse, error) {
	c.acks = append(c.acks, req.GetGrantId())
	return v1.AckResponse_builder{}.Build(), nil
}

func TestRemoteBatchRetry(t *testing.T) {
	t.Parallel()
	client := new(batchPullClient)
	app := New(client)
	r := NewView(app, "batch").r
	var count int
	var failure error
	r.batch = func(_ context.Context, records []store.Record) (int, error) {
		if len(records) != 2 || records[0].Shard != 2 || records[0].Position == records[1].Position {
			t.Fatalf("unexpected records: %+v", records)
		}
		return count, failure
	}
	batch, _ := client.PullDelivery(t.Context(), nil)
	var records []store.Record
	for _, e := range batch.GetGrant().GetRecords() {
		rec, err := celltail.Decode(e)
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, rec)
	}
	for _, count = range []int{1, 3} {
		if _, err := r.runRemoteBatch(t.Context(), records); err == nil || err.Error() != "urdr: remote batch observer did not consume all records" {
			t.Fatal(err)
		}
	}
	failure = errors.New("handler failed")
	if _, err := r.runRemoteBatch(t.Context(), records); err != failure {
		t.Fatal(err)
	}
	count, failure = 2, nil
	if _, err := r.runRemoteBatch(t.Context(), records); err != nil {
		t.Fatal(err)
	}
	r.relay = &Relay{r: r}
	failure = errors.New("unexpected observer")
	if _, err := r.runRemoteBatch(t.Context(), records); err != nil {
		t.Fatal(err)
	}
}
