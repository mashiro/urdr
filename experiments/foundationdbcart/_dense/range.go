package main

import (
	"bytes"
	"errors"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

var errReadWindow = errors.New("audit read window elapsed")

type auditPrefix struct {
	n    uint64
	last tuple.Versionstamp
}

// auditRanges reuses one read version for a bounded shard. An overlong
// scan or a transaction retry restarts the same cut with independent pages.
func (g *gateway) auditRanges(j int, total uint64, last string) (auditPrefix, error) {
	if g.shardRead {
		started := time.Now()
		attempted := false
		result, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			if attempted {
				return nil, errReadWindow
			}
			attempted = true
			opts := g.auditOptions()
			var next *fdb.RangeResult
			// Hitting the byte limit can skip the prefetched log page.
			var pendingBegin fdb.Key
			request := func(begin, end fdb.Key) *fdb.RangeResult {
				r := tx.GetRange(fdb.KeyRange{Begin: begin, End: end}, opts)
				return &r
			}
			return g.compareRanges(j, total, last, func(begin, end fdb.Key, remaining int) ([]fdb.KeyValue, error) {
				if time.Since(started) >= time.Second {
					return nil, errReadWindow
				}
				if next == nil || !bytes.Equal(pendingBegin, begin) {
					next = request(begin, end)
				}
				rows := next.GetSliceOrPanic()
				next = nil
				// Only overlap decoding with a page this cut still needs.
				// A failed comparison abandons the future with the transaction.
				if len(rows) > 0 && len(rows) < remaining && time.Since(started) < time.Second {
					pendingBegin = afterPage(rows)
					next = request(pendingBegin, end)
				}
				return rows, nil
			})
		})
		if err == nil {
			return result.(auditPrefix), nil
		}
		if !errors.Is(err, errReadWindow) {
			return auditPrefix{}, err
		}
	}
	return g.compareRanges(j, total, last, g.auditRows)
}

// compareRanges compares one immutable log cut with its history in key order.
// Verify one bounded prefix. The caller resumes point checks immediately
// after it so one extra event cannot force point reads for the entire cut.
func (g *gateway) compareRanges(j int, total uint64, last string, read func(fdb.Key, fdb.Key, int) ([]fdb.KeyValue, error)) (auditPrefix, error) {
	prefix := g.key("log", j)
	begin := prefix
	end := fdb.Key(last + "\x00")
	history := g.familyKey("history", j)
	type entry struct {
		stamp tuple.Versionstamp
		value []byte
	}
	limit := min(total, 65536)
	expected := make(map[string]entry, limit)
	var checked auditPrefix
	size := 0
	var upper string
	// Unmarshal resets the record. Only the packed key and original bytes survive each iteration.
	var rec v.ClusterRecord
logPages:
	for checked.n < limit {
		rows, e := read(begin, end, int(limit-checked.n))
		if e != nil {
			return auditPrefix{}, e
		}
		if len(rows) == 0 {
			return auditPrefix{}, gap()
		}
		for _, row := range rows {
			stamp, e := g.decodeLogRow(j, prefix, row, &rec)
			if e != nil {
				return auditPrefix{}, e
			}
			// decodeLogRow already checked the shard. Only the tuple suffix varies.
			k := string(tuple.Tuple{rec.GetStreamId(), rec.GetVersion()}.Pack())
			if _, dup := expected[k]; dup {
				return auditPrefix{}, gap()
			}
			size += len(history) + len(k) + len(row.Value) + 12
			if size > 8<<20 {
				break logPages
			}
			checked.n++
			checked.last = stamp
			expected[k] = entry{stamp, row.Value}
			upper = max(upper, k)
		}
		begin = afterPage(rows)
		if g.auditPause != nil {
			g.auditPause()
		}
	}
	if checked.n > limit || (checked.n == total) != bytes.Equal(begin, end) {
		return auditPrefix{}, gap()
	}
	begin = history
	end = append(append(bytes.Clone(history), upper...), 0)
	for len(expected) > 0 {
		rows, e := read(begin, end, len(expected))
		if e != nil {
			return auditPrefix{}, e
		}
		if len(rows) == 0 {
			return auditPrefix{}, gap()
		}
		for _, row := range rows {
			suffix, valid := bytes.CutPrefix(row.Key, history)
			if !valid {
				return auditPrefix{}, gap()
			}
			key := string(suffix)
			want, ok := expected[key]
			// Later commits can sort inside this history range.
			if !ok {
				continue
			}
			if len(row.Value) < 12 || decodeStamp(row.Value[:12]) != want.stamp || !bytes.Equal(row.Value[12:], want.value) {
				return auditPrefix{}, gap()
			}
			delete(expected, key)
		}
		begin = afterPage(rows)
	}
	return checked, nil
}

func afterPage(rows []fdb.KeyValue) fdb.Key {
	return append(bytes.Clone(rows[len(rows)-1].Key), 0)
}

func (g *gateway) auditRows(begin, end fdb.Key, _ int) ([]fdb.KeyValue, error) {
	page, e := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		return tx.GetRange(fdb.KeyRange{Begin: begin, End: end}, g.auditOptions()).GetSliceOrPanic(), nil
	})
	if e != nil {
		return nil, e
	}
	return page.([]fdb.KeyValue), nil
}

// The auditor consumes every row in a bounded page. Request the full
// page from the first batch instead of switching modes during iteration.
func (g *gateway) auditOptions() fdb.RangeOptions {
	opts := fdb.RangeOptions{Limit: 256, Mode: fdb.StreamingModeLarge}
	if g.exactAudit {
		opts.Mode = fdb.StreamingModeExact
	}
	return opts
}
