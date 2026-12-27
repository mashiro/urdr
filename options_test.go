package urdr_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

func TestNewSharedOptions(t *testing.T) {
	opts := make([]urdr.Option, 2)
	opts[0] = urdr.WithMaxAttempts(2)
	client := urdrtest.NewCluster()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { urdr.New(client, opts[:1]...) })
	}
	wg.Wait()
	if opts[1] != nil {
		t.Fatal("New wrote beyond the caller slice")
	}
}

type haltedCell struct{ urdr.Cell }

func (haltedCell) SubscriberProgress(_ context.Context, names []string) ([]urdr.Progress, error) {
	return []urdr.Progress{{Source: "source", Name: names[0], TotalEvents: 5, Behind: 2, Lag: time.Second, Err: connect.NewError(connect.CodeDataLoss, "halted"), Stopped: true, Failing: "position", Since: time.Unix(8, 9).UTC(), UpdatedAt: time.Unix(10, 11).UTC(), Paused: true}}, nil
}

func TestAppReportsHaltedSubscriber(t *testing.T) {
	app := urdr.New(haltedCell{urdrtest.NewCluster()})
	urdr.NewAction(app, "halted")
	got, err := ops.ReadStatus(t.Context(), app)
	if err != nil || len(got.Groups) != 1 || !got.Groups[0].Stopped || got.Groups[0].Err == nil {
		t.Fatalf("lost subscriber halt: %+v, %v", got, err)
	}
}
