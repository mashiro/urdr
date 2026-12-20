//go:build fdb

package foundationdb

import (
	"bytes"
	"crypto/rand"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/storetest"
)

const clusterFile = "/tmp/4500.cluster"

func TestExclusiveLayout(t *testing.T) {
	for range 8 {
		domain := rand.Text()
		start := make(chan struct{})
		result := make(chan error, 2)
		for _, n := range []int{2, 4} {
			go func() { <-start; _, err := OpenStore(clusterFile, domain, domain, n); result <- err }()
		}
		close(start)
		a, b := <-result, <-result
		if (a == nil) == (b == nil) {
			t.Fatalf("opens: %v / %v", a, b)
		}
	}
}

func TestLegacyLayout(t *testing.T) {
	if err := fdb.APIVersion(740); err != nil {
		t.Fatal(err)
	}
	db, err := fdb.OpenDatabase(clusterFile)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"legacy", "layout only", "source only", "orphan log", "mixed", "orphan store", "orphan chunks"} {
		t.Run(mode, func(t *testing.T) {
			domain, source := rand.Text(), rand.Text()
			layout := tuple.Tuple{"dense", "layout", domain}
			owner := tuple.Tuple{"dense", "source", source}
			data := tuple.Tuple{[]byte(domain), "log", 0}
			config := tuple.Tuple{17, source, 2, "cart"}.Pack()
			binding := []byte(domain)
			value := []byte("sentinel")
			switch mode {
			case "layout only":
				binding, value = nil, nil
			case "source only":
				config, value = nil, nil
			case "mixed":
				config = tuple.Tuple{"store-v1", source, 2}.Pack()
			case "orphan log":
				config, binding = nil, nil
			case "orphan store":
				config, binding = nil, nil
				data = tuple.Tuple{"urdr-store", domain, "head", 0}
			case "orphan chunks":
				config, binding = nil, nil
				data = tuple.Tuple{"urdr-chunks", "urdr-store", domain, "log", 0, 1, 0}
			}
			_, err := db.Transact(func(tx fdb.Transaction) (any, error) {
				if config != nil {
					tx.Set(layout, config)
				}
				if binding != nil {
					tx.Set(owner, binding)
				}
				if value != nil {
					tx.Set(data, value)
				}
				return nil, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := OpenStore(clusterFile, domain, source, 2); err == nil {
				t.Fatal("accepted legacy domain")
			}
			_, err = db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
				if !bytes.Equal(tx.Get(layout).MustGet(), config) ||
					!bytes.Equal(tx.Get(owner).MustGet(), binding) ||
					!bytes.Equal(tx.Get(data).MustGet(), value) {
					t.Error("legacy data changed")
				}
				return nil, nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStore(t *testing.T) {
	storetest.TestStore(t, func(t *testing.T) storetest.Harness {
		domain := rand.Text()
		open := func() store.Store {
			s, err := OpenStore(clusterFile, domain, domain, 4)
			if err != nil {
				t.Fatal(err)
			}
			return s
		}
		return storetest.Harness{Open: open, Lapse: func() {
			s := open().(*localStore)
			err := s.run(t.Context(), func(tx *transaction) error {
				past := time.Now().Add(-time.Hour)
				for _, sc := range tx.schedules() {
					tx.removeSchedule(sc)
					sc.Next = past
					tx.saveSchedule(sc)
				}
				for _, r := range list[request](tx, tx.key("request")) {
					r.Claim = past
					tx.put(tx.key("request", r.ID), r)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}}
	})
}

func TestLargeRecord(t *testing.T) {
	domain := rand.Text()
	s, err := OpenStore(clusterFile, domain, domain, 2)
	if err != nil {
		t.Fatal(err)
	}
	ref := store.StreamRef{Type: "upload", ID: "one"}
	data := bytes.Repeat([]byte{0, 1, 2, 3}, 65536)
	rs, err := s.Append(t.Context(), store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "received", Data: data}}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Event(t.Context(), rs[0].Key())
	if err != nil || !bytes.Equal(data, got.Data) {
		t.Fatalf("read %d bytes: %v", len(got.Data), err)
	}
	history, err := store.Collect(s.Load(t.Context(), ref, store.Range{}))
	if err != nil || len(history) != 1 || !bytes.Equal(history[0].Data, data) {
		t.Fatalf("history: %v", err)
	}
	if err := s.Delete(t.Context(), ref, nil); err != nil {
		t.Fatal(err)
	}
}

func TestStoreReservations(t *testing.T) {
	domain, source := rand.Text(), rand.Text()
	if _, err := OpenStore(clusterFile, domain, source, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(clusterFile, rand.Text(), source, 2); err == nil {
		t.Fatal("accepted reused source")
	}
	if _, err := OpenStore(clusterFile, domain, rand.Text(), 2); err == nil {
		t.Fatal("accepted changed source")
	}
	if _, err := OpenStore(clusterFile, domain, source, 4); err == nil {
		t.Fatal("accepted changed shard count")
	}
}
