package main

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// Only the disposable overlay installs this header on internal requests.
type operationKey struct{}

const operationHeader = "X-Trial-Operation"

func label(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		op := path.Base(r.URL.Path)
		if op == "ReadHistory" || op == "LookupDecision" {
			op = r.Header.Get(operationHeader)
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), operationKey{}, op)))
	})
}

type labelledTransport struct{ http.RoundTripper }

func (t labelledTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if op, ok := r.Context().Value(operationKey{}).(string); ok {
		r = r.Clone(r.Context())
		r.Header.Set(operationHeader, op)
	}
	return t.RoundTripper.RoundTrip(r)
}

var overlap = os.Getenv("READ_OVERLAP") == "1"

func eligible(op string, after, through uint64) bool {
	return op == "GetCart" && through == 0 && after > 0 && after <= ^uint64(0)-257
}

type readCounters struct {
	outcome, head, fetch, elapsed, rows histogram
	equal, eligible, needed, early      atomic.Uint64
}
type operations struct{ create, add, cart, totals, other readCounters }

var active atomic.Pointer[operations]

func init() { active.Store(new(operations)) }

func (o *operations) group(op string) *readCounters {
	switch op {
	case "CreateCart":
		return &o.create
	case "AddItem":
		return &o.add
	case "GetCart":
		return &o.cart
	case "GetTotals":
		return &o.totals
	default:
		return &o.other
	}
}

func readSummary(old *window) map[string]map[string]stats {
	o := active.Swap(new(operations))
	data := map[string]map[string]stats{"commit": old.commit.summary(), "ack": old.ack.summary()}
	for _, op := range []string{"CreateCart", "AddItem", "GetCart", "GetTotals", "other"} {
		c := o.group(op)
		data[op] = map[string]stats{
			"outcome": c.outcome.summary(), "head": c.head.summary(), "fetch": c.fetch.summary(),
			"elapsed": c.elapsed.summary(), "rows": c.rows.summary(),
			"equal": {N: c.equal.Load()}, "eligible": {N: c.eligible.Load()},
			"needed": {N: c.needed.Load()}, "early": {N: c.early.Load()},
		}
	}
	return data
}

type pageRead struct {
	op       string
	counters *readCounters
	start    time.Time
	pending  *fdb.RangeResult
}

func observePage(ctx context.Context) *pageRead {
	op, _ := ctx.Value(operationKey{}).(string)
	return &pageRead{op: op, counters: active.Load().group(op)}
}

func (p *pageRead) prior(f fdb.FutureByteSlice) []byte {
	start := time.Now()
	b := f.MustGet()
	p.counters.outcome.add(uint64(time.Since(start).Microseconds()))
	return b
}

func pageRange(tx fdb.ReadTransaction, id string, after, end uint64) fdb.RangeResult {
	return tx.GetRange(fdb.KeyRange{Begin: history(id, after+1), End: history(id, end)}, fdb.RangeOptions{Limit: 256})
}

func (p *pageRead) current(tx fdb.ReadTransaction, id string, after, through uint64, f fdb.FutureByteSlice) uint64 {
	p.start = time.Now()
	can := eligible(p.op, after, through)
	if can && overlap {
		result := pageRange(tx, id, after, after+257)
		p.pending = &result
		p.counters.early.Add(1)
	}
	start := time.Now()
	n := version(f.MustGet())
	p.counters.head.add(uint64(time.Since(start).Microseconds()))
	if n == after {
		p.counters.equal.Add(1)
	}
	if can {
		p.counters.eligible.Add(1)
		if n > after {
			p.counters.needed.Add(1)
		}
	}
	return n
}

func (p *pageRead) done() {
	p.counters.elapsed.add(uint64(time.Since(p.start).Microseconds()))
}

func (p *pageRead) rangeRows(tx fdb.ReadTransaction, id string, after, n uint64) []fdb.KeyValue {
	start := time.Now()
	var rows []fdb.KeyValue
	if p.pending == nil {
		rows = pageRange(tx, id, after, n+1).GetSliceOrPanic()
	} else {
		rows = p.pending.GetSliceOrPanic()
		// The head is authoritative even if a malformed log has a longer suffix.
		end := history(id, n+1)
		for len(rows) > 0 && bytes.Compare(rows[len(rows)-1].Key, end) >= 0 {
			rows = rows[:len(rows)-1]
		}
	}
	p.counters.fetch.add(uint64(time.Since(start).Microseconds()))
	p.counters.rows.add(uint64(len(rows)))
	p.done()
	return rows
}
