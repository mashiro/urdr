package main

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

type waitingGateway struct {
	entered chan string
	release chan struct{}
}

func (g waitingGateway) RoundTrip(r *http.Request) (*http.Response, error) {
	g.entered <- r.URL.Path
	if r.URL.Path == urdrv1connect.ClusterServicePullProcedure {
		<-g.release
	}
	return &http.Response{StatusCode: 200, Body: http.NoBody}, nil
}

func TestPullGate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := waitingGateway{make(chan string, 5), make(chan struct{})}
		rt := newPullGate(g, nil)
		var wg sync.WaitGroup
		call := func(ctx context.Context, path string) {
			wg.Go(func() {
				req, _ := http.NewRequestWithContext(ctx, "POST", "http://gateway"+path, nil)
				res, err := rt.RoundTrip(req)
				if err != ctx.Err() {
					t.Errorf("%s: %v", path, err)
				}
				if res != nil {
					res.Body.Close()
				}
			})
			synctest.Wait()
		}
		const pull = urdrv1connect.ClusterServicePullProcedure
		const ack = urdrv1connect.ClusterServiceAckProcedure
		call(t.Context(), pull)
		call(t.Context(), pull)
		ctx, cancel := context.WithCancel(t.Context())
		call(ctx, pull)
		cancel()
		call(t.Context(), ack)
		if len(g.entered) != 2 || <-g.entered != pull || <-g.entered != ack {
			t.Error("only the first pull and the ack should enter")
		}
		close(g.release)
		wg.Wait()
		if len(g.entered) != 1 || <-g.entered != pull {
			t.Error("waiting pull did not resume alone")
		}
	})
}
