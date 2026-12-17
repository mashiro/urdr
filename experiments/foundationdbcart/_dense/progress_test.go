//go:build densesystem

package main

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

type progressDB struct {
	fdb.Transactor
	points, ranges int
}

type progressRead struct {
	fdb.ReadTransaction
	db *progressDB
}

func (d *progressDB) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	return d.Transactor.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		d.points, d.ranges = 0, 0
		return fn(progressRead{tx, d})
	})
}

func (r progressRead) Get(k fdb.KeyConvertible) fdb.FutureByteSlice {
	r.db.points++
	return r.ReadTransaction.Get(k)
}

func (r progressRead) GetRange(bounds fdb.Range, opts fdb.RangeOptions) fdb.RangeResult {
	r.db.ranges++
	return r.ReadTransaction.GetRange(bounds, opts)
}

func TestStampedProgress(t *testing.T) {
	for _, mode := range []string{"0", "1"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("FDB_STAMPED", mode)
			g, _ := pair(t, 64)
			db := &progressDB{Transactor: g.db}
			g.db = db
			var order binary.ByteOrder = binary.BigEndian
			if mode == "1" {
				order = binary.LittleEndian
			}
			write := func(fn func(fdb.Transaction)) {
				t.Helper()
				_, err := g.db.Transact(func(tx fdb.Transaction) (any, error) {
					fn(tx)
					return nil, nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			check := func(committed, acked uint64) {
				t.Helper()
				a, e := sysProgress(g, time.Now())
				if e != nil || a.Committed != committed || a.Acked != acked {
					t.Fatal(a, e)
				}
				if db.points != 0 || db.ranges != 2 {
					t.Fatal("progress points and ranges", db.points, db.ranges)
				}
			}
			check(0, 0)
			seed := func(begin, end int) {
				t.Helper()
				write(func(tx fdb.Transaction) {
					tx.Set(g.key("lane", "other", 1), []byte("unrelated"))
					for j := begin; j < end; j++ {
						b := make([]byte, 8)
						order.PutUint64(b, uint64(j+1))
						tx.Set(g.key("counter", j), b)
						if j%2 == 1 {
							tx.Set(g.key("lane", projectionName, j), encode(lane{Generation: 1, Checkpoint: uint64(j + 1)}))
						}
					}
				})
			}
			seed(0, 4)
			check(10, 6)
			seed(4, 64)
			check(2080, 1056)
			extra := append(g.key("counter", 63), 0)
			write(func(tx fdb.Transaction) { tx.Set(extra, []byte{1}) })
			if _, err := sysProgress(g, time.Now()); err == nil {
				t.Fatal("extra row silently truncated")
			}
			write(func(tx fdb.Transaction) { tx.Clear(extra) })
			check(2080, 1056)
			key := g.key("lane", projectionName, 0)
			for _, bad := range [][]byte{encode(lane{Generation: 1, Checkpoint: 2}), []byte("bad")} {
				write(func(tx fdb.Transaction) { tx.Set(key, bad) })
				if _, err := sysProgress(g, time.Now()); err == nil {
					t.Fatal("invalid lane was counted")
				}
			}
			write(func(tx fdb.Transaction) {
				tx.Set(key, encode(lane{Generation: 1, Checkpoint: 1}))
				tx.Set(g.key("counter", 63), []byte{1})
			})
			if _, err := sysProgress(g, time.Now()); err == nil {
				t.Fatal("malformed final counter was counted")
			}
		})
	}
}
