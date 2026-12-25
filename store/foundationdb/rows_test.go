package foundationdb

import (
	"fmt"
	"slices"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// TestStoreRowsBesideCommands changes streams between the reads of StoreRows and
// its commit. The rows must end up right, and only what has changed may stay
// outdated while there are few changes.
func TestStoreRowsBesideCommands(t *testing.T) {
	const list, n = "carts", 12
	all := make([]string, n)
	for i := range all {
		all[i] = fmt.Sprintf("s%02d", i)
	}
	row := func(id string, version uint64) *v.StreamRow {
		return v.StreamRow_builder{StreamId: id, Version: version, Row: v.RowChange_builder{
			List: list, Indexes: []string{""}, Keys: []*v.RowKey{new(v.RowKey)}, Data: fmt.Append(nil, version),
		}.Build()}.Build()
	}
	storeRows := func(g *gateway, fill bool, rows ...*v.StreamRow) error {
		return emissionStore{g}.Update(t.Context(), func(tx emission.Tx) error { return tx.StoreRows("cart", rows, fill) })
	}
	for _, test := range []struct {
		name string
		// run changes streams during an attempt, which counts from 0.
		run func(c *emissionCell, attempt int)
		// outdated has the marked streams afterwards, and rows the versions of
		// the rows that are not 1. None is 0.
		outdated []string
		rows     map[string]uint64
		// filled has the streams that only a fill marks.
		filled   []string
		attempts int
	}{
		{name: "nothing", attempts: 1},
		{
			name:     "one stream all the time",
			run:      func(c *emissionCell, attempt int) { c.event("s00", uint64(attempt)+1) },
			outdated: all[:1], attempts: 2,
		},
		{
			name:     "another stream each time",
			run:      func(c *emissionCell, attempt int) { c.event(all[attempt], 1) },
			outdated: all, attempts: promptAttempts + 1,
		},
		{
			name: "a deletion at last",
			run: func(c *emissionCell, attempt int) {
				if attempt < promptAttempts {
					c.event(all[attempt], 1)
				} else if attempt == promptAttempts {
					_, err := c.other.DeleteStream(c.t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "s11"}.Build())
					c.must(err)
				}
			},
			outdated: all[:11], rows: map[string]uint64{"s11": 0}, attempts: promptAttempts + 2,
		},
		{
			name: "a newer row at last",
			run: func(c *emissionCell, attempt int) {
				if attempt < promptAttempts {
					c.event(all[attempt], 1)
				} else if attempt == promptAttempts {
					c.event("s11", 1)
					c.must(storeRows(c.other, false, row("s11", 2)))
				}
			},
			outdated: all[:11], rows: map[string]uint64{"s11": 2}, filled: all[11:], attempts: promptAttempts + 2,
		},
	} {
		for _, fill := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, fill %v", test.name, fill), func(t *testing.T) {
				c := openEmissionCell(t)
				c.must(c.Migrate(t.Context()))
				rows := make([]*v.StreamRow, n)
				for i, id := range all {
					c.event(id, 0)
					rows[i] = row(id, 1)
				}
				_, err := c.db.Transact(func(tx fdb.Transaction) (any, error) {
					for _, id := range all {
						tx.Set(c.markKey(list, id), nil)
					}
					return nil, nil
				})
				c.must(err)
				attempt := 0
				var run func()
				run = func() {
					if test.run != nil {
						test.run(c, attempt)
					}
					attempt++
					c.mid.run = run
				}
				c.mid.attempts, c.mid.run = 0, run
				c.must(storeRows(c.gateway, fill, rows...))
				c.mid.run = nil
				if c.mid.attempts != test.attempts {
					t.Errorf("%d attempts, want %d", c.mid.attempts, test.attempts)
				}
				_, err = c.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
					var marked []string
					for _, id := range all {
						if tx.Get(c.markKey(list, id)).MustGet() != nil {
							marked = append(marked, id)
						}
						want, other := test.rows[id]
						if !other {
							want = 1
						}
						var got uint64
						if raw := tx.Get(c.streamKey("row-of", store.StreamRef{Type: "cart", ID: id}, list, "")).MustGet(); raw != nil {
							p, err := unpackPlace("", raw)
							if err != nil {
								return nil, err
							}
							got = p.version
						}
						if got != want {
							t.Errorf("the row of %s is from version %d, want %d", id, got, want)
						}
					}
					want := slices.Clone(test.outdated)
					if fill {
						want = append(want, test.filled...)
					}
					if !slices.Equal(marked, want) {
						t.Errorf("%q are outdated, want %q", marked, want)
					}
					return nil, nil
				})
				c.must(err)
			})
		}
	}
}

// event stores the next event of a cart from another process.
func (c *emissionCell) event(id string, version uint64) {
	c.t.Helper()
	_, err := c.other.CommitDecision(c.t.Context(), decision(id, fmt.Sprint(version), version, 1))
	c.must(err)
}
