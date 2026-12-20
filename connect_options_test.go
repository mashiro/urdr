package urdr_test

import (
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/urdrtest"
)

func TestConnectClientSharedOptions(t *testing.T) {
	opts := make([]urdr.Option, 2)
	opts[0] = urdr.WithMaxAttempts(2)
	client := urdrtest.NewCluster("task")
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { urdr.ConnectClient(client, opts[:1]...) })
	}
	wg.Wait()
	if opts[1] != nil {
		t.Fatal("ConnectClient wrote beyond the caller slice")
	}
}
