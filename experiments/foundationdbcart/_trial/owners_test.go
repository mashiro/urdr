package main

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

// TestLocalOwners samples a real key per cart prefix and storage range.
// A second invocation verifies the same keys after the workload stops.
func TestLocalOwners(t *testing.T) {
	input := os.Getenv("CART_KEYS")
	if input == "" {
		t.Skip("requires a disposable local cart cluster")
	}
	var keys []string
	if err := json.Unmarshal([]byte(input), &keys); err != nil {
		t.Fatal(err)
	}
	db := openService().db.(fdb.Database)
	if len(keys) == 0 {
		for _, prefix := range []fdb.Key{tuple.Tuple{"e"}.Pack(), tuple.Tuple{"h"}.Pack(), tuple.Tuple{"o"}.Pack(), fdb.Key("L")} {
			span, err := fdb.PrefixRange(prefix)
			if err != nil {
				t.Fatal(err)
			}
			boundaries, err := db.LocalityGetBoundaryKeys(span, 128, 0)
			if err != nil {
				t.Fatal(err)
			}
			for _, start := range append([]fdb.Key{prefix}, boundaries...) {
				result, err := db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
					return tx.GetRange(fdb.KeyRange{Begin: start, End: span.End}, fdb.RangeOptions{Limit: 1}).GetSliceWithError()
				})
				if err != nil {
					t.Fatal(err)
				}
				rows := result.([]fdb.KeyValue)
				if len(rows) > 0 {
					keys = append(keys, hex.EncodeToString(rows[0].Key))
				}
			}
		}
	}
	owners := make(map[string][]string)
	for _, encoded := range keys {
		key, err := hex.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		result, err := db.Transact(func(tx fdb.Transaction) (any, error) {
			if tx.Get(fdb.Key(key)).MustGet() == nil {
				return nil, nil
			}
			return tx.LocalityGetAddressesForKey(fdb.Key(key)).Get()
		})
		if err != nil || result == nil {
			t.Fatalf("key %s unavailable: %v", encoded, err)
		}
		owners[encoded] = result.([]string)
	}
	data, err := json.Marshal(owners)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("owners %s", data)
}
