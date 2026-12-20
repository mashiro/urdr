//go:build fdb

package foundationdb_test

import (
	"crypto/rand"
	"testing"

	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/storetest"
)

const clusterFile = "/tmp/4500.cluster"

func TestExclusiveLayout(t *testing.T) {
	for range 8 {
		domain := rand.Text()
		start := make(chan struct{})
		result := make(chan error, 2)
		go func() { <-start; _, err := foundationdb.Open(clusterFile, domain, domain, 2, "task"); result <- err }()
		go func() { <-start; _, err := foundationdb.OpenStore(clusterFile, domain, domain, 2); result <- err }()
		close(start)
		a, b := <-result, <-result
		if (a == nil) == (b == nil) {
			t.Fatalf("opens: %v / %v", a, b)
		}
		_, a = foundationdb.Open(clusterFile, domain, domain, 2, "task")
		_, b = foundationdb.OpenStore(clusterFile, domain, domain, 2)
		if (a == nil) == (b == nil) {
			t.Fatalf("reopens: %v / %v", a, b)
		}
	}
}

func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Harness {
		domain := rand.Text()
		return storetest.Harness{Open: func() store.Store {
			s, err := foundationdb.OpenStore(clusterFile, domain, domain, 4)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}}
	})
}
