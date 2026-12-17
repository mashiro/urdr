//go:build fdbnative

package main

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

type cursor struct {
	seen uint64
	pos  string
}

type page struct {
	before, after cursor
	lag           uint64
	scanned       int
	rows          []fdb.KeyValue
}

// probe uses one subscriber and shard zero on a fresh private namespace.
type probe struct {
	space
	db   fdb.Database
	gate func(fdb.Transaction) error
}

func (p probe) lane() lane          { return lane{p.source, 0} }
func (p probe) checkpoint() fdb.Key { return fdb.Key(p.source + "checkpoint") }

func (p probe) status(tx fdb.Transaction) (cursor, uint64, error) {
	total := tx.Snapshot().Get(fdb.Key(p.lane().counter()))
	raw := tx.Get(p.checkpoint()).MustGet()
	var c cursor
	if raw != nil {
		if len(raw) != 8+p.width() {
			return cursor{}, 0, gap
		}
		c = cursor{decode(string(raw)), string(raw[8:])}
		if c.seen == 0 || !p.sparse && decode(c.pos) != c.seen {
			return cursor{}, 0, gap
		}
	}
	lag, err := p.lag(string(total.MustGet()), c.seen)
	return c, lag, err
}

func (p probe) width() int {
	if p.sparse {
		return 12
	}
	return 8
}

func (p probe) envelopes(rows []fdb.KeyValue) error {
	for _, row := range rows {
		prefix := p.lane().prefix()
		if len(row.Key) != len(prefix)+p.width() || string(row.Key[:len(prefix)]) != prefix || len(row.Value) != 160 {
			return gap
		}
		data := string(row.Value)
		id := decode(data)
		if id > 1<<32-1 || route(uint32(id)) != 0 || decode(data[8:]) == 0 {
			return gap
		}
		if p.sparse && uint64(row.Key[len(row.Key)-2])*256+uint64(row.Key[len(row.Key)-1]) != decode(data[24:]) {
			return gap
		}
	}
	return nil
}

func (p probe) copies(tx fdb.Transaction, rows []fdb.KeyValue) error {
	if err := p.envelopes(rows); err != nil {
		return err
	}
	copies := make([]fdb.FutureByteSlice, len(rows))
	for i, row := range rows {
		copies[i] = tx.Get(fdb.Key(p.source + "e" + string(row.Value[:16])))
	}
	for i, row := range rows {
		if string(copies[i].MustGet()) != string(row.Value)+string(row.Key[len(p.lane().prefix()):]) {
			return gap
		}
	}
	return nil
}

func (p probe) passed(r record) (bool, error) {
	if r.lane != p.lane() || len(r.pos) != p.width() {
		return false, gap
	}
	v, err := p.db.Transact(func(tx fdb.Transaction) (any, error) {
		if p.gate != nil {
			if e := p.gate(tx); e != nil {
				return nil, e
			}
		}
		c, _, err := p.status(tx)
		if err != nil {
			return nil, err
		}
		key := fdb.Key(r.key())
		row := fdb.KeyValue{Key: key, Value: tx.Get(key).MustGet()}
		if err := p.copies(tx, []fdb.KeyValue{row}); err != nil {
			return nil, err
		}
		return c.pos >= r.pos, nil
	})
	if err != nil {
		return false, err
	}
	return v.(bool), nil
}

// read rechecks a prior page on ACK. Appends after its end stay pending.
func (p probe) read(ack *page) (page, error) {
	v, err := p.db.Transact(func(tx fdb.Transaction) (any, error) {
		return p.window(tx, ack, false)
	})
	if err != nil {
		return page{}, err
	}
	return v.(page), nil
}

func (p probe) window(tx fdb.Transaction, ack *page, trusted bool) (any, error) {
	c, lag, err := p.status(tx)
	if err != nil {
		return nil, err
	}
	n := min(lag, pageSize)
	if ack != nil {
		if ack.before != c || ack.after.seen <= c.seen || ack.after.seen-c.seen > n {
			return nil, gap
		}
		n = ack.after.seen - c.seen
	}
	prefix := p.lane().prefix()
	r, err := fdb.PrefixRange([]byte(prefix))
	if err != nil {
		return nil, err
	}
	if c.pos != "" {
		r.Begin = fdb.Key(prefix + c.pos + "\x00")
	}
	opts := fdb.RangeOptions{Limit: pageSize}
	if p.sparse && !trusted {
		opts.Limit = 0
	}
	rows := tx.Snapshot().GetRange(r, opts).GetSliceOrPanic()
	if trusted {
		if uint64(len(rows)) != min(lag, pageSize) {
			return nil, gap
		}
	} else if err := p.validateWindow(lag, len(rows)); err != nil {
		return nil, err
	}
	result := page{before: c, after: c, lag: lag, scanned: len(rows)}
	if n == 0 {
		return result, nil
	}
	rows = rows[:n]
	if !p.sparse {
		for i, row := range rows {
			if string(row.Key) != prefix+number(c.seen+uint64(i)+1) {
				return nil, gap
			}
		}
	}
	result.rows = rows
	if trusted {
		if err := p.envelopes(rows); err != nil {
			return nil, err
		}
	} else if err := p.copies(tx, rows); err != nil {
		return nil, err
	}
	result.after = cursor{c.seen + n, string(rows[n-1].Key[len(prefix):])}
	if ack != nil {
		if ack.after != result.after {
			return nil, gap
		}
		r.End = fdb.Key(prefix + result.after.pos + "\x00")
		if err := tx.AddReadConflictRange(r); err != nil {
			return nil, err
		}
		tx.Set(p.checkpoint(), []byte(number(result.after.seen)+result.after.pos))
	}
	return result, nil
}

func (p probe) append(t *testing.T, c command) []record {
	t.Helper()
	var o ownership
	x := submit(&o, p.db, p.space, c)
	if x.err != nil || x.replay {
		t.Fatal(x.err, x.replay)
	}
	return x.rows
}

func (p probe) change(t *testing.T, key string, value []byte) {
	t.Helper()
	_, err := p.db.Transact(func(tx fdb.Transaction) (any, error) {
		if value == nil {
			tx.Clear(fdb.Key(key))
		} else {
			tx.Set(fdb.Key(key), value)
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func (p probe) faults(t *testing.T) {
	cs := schedule("shard", 4)
	var rs []record
	for _, c := range cs[:3] {
		rs = append(rs, p.append(t, c)...)
	}
	first, err := p.read(nil)
	if err != nil || first.lag != 3 {
		t.Fatal(first, err)
	}
	if ok, err := p.passed(rs[0]); ok || err != nil {
		t.Fatal(ok, err)
	}
	for i, row := range rs {
		data := cs[i].envelope(0, 1)
		for _, kv := range [][2]string{{row.key(), data}, {p.source + "e" + data[:16], data + row.pos}} {
			p.change(t, kv[0], nil)
			if _, err := p.read(nil); !errors.Is(err, gap) {
				t.Fatal("Pull skipped missing record", i, err)
			}
			if _, err := p.read(&first); !errors.Is(err, gap) {
				t.Fatal("ACK skipped missing record", i, err)
			}
			if _, err := p.passed(row); !errors.Is(err, gap) {
				t.Fatal("Passed accepted missing record", i, err)
			}
			p.change(t, kv[0], []byte(kv[1]))
		}
	}
	cs[3].streams = slices.Repeat(cs[3].streams, 4)
	siblings := p.append(t, cs[3])
	if _, err := p.read(&first); err != nil {
		t.Fatal(err)
	}
	if _, err := p.read(&first); !errors.Is(err, gap) {
		t.Fatal("stale ACK", err)
	}
	second, err := p.read(nil)
	if err != nil || second.lag != 4 || second.after.seen != 7 || second.after.pos != siblings[3].pos {
		t.Fatal(second, err)
	}
	if _, err := p.read(&second); err != nil {
		t.Fatal(err)
	}
	for _, r := range append(rs, siblings...) {
		if ok, err := p.passed(r); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}
	fake := rs[1]
	fake.pos = string(make([]byte, p.width()))
	if _, err := p.passed(fake); !errors.Is(err, gap) {
		t.Fatal("phantom target", err)
	}
	p.change(t, rs[0].key(), nil)
	if _, err := p.passed(rs[0]); !errors.Is(err, gap) {
		t.Fatal("missing acknowledged record", err)
	}
	empty, err := p.read(nil)
	if err != nil || empty.lag != 0 {
		t.Fatal(empty, err)
	}
}

func (p probe) delayed(t *testing.T) {
	cs := schedule("shard", 2)
	tx, err := p.db.CreateTransaction()
	if err != nil {
		t.Fatal(err)
	}
	tx.GetReadVersion().MustGet()
	fast := p.append(t, cs[1])[0]
	first, err := p.read(nil)
	if err != nil || first.after.pos != fast.pos {
		t.Fatal(first, err)
	}
	if _, err := p.read(&first); err != nil {
		t.Fatal(err)
	}
	late, replay, err := attempt(tx, p.space, cs[0])
	if err != nil || replay || late[0].pos <= fast.pos {
		t.Fatal("late insert", replay, err)
	}
	next, err := p.read(nil)
	if err != nil || next.lag != 1 || next.after.pos != late[0].pos {
		t.Fatal(next, err)
	}
}

func TestDelivery(t *testing.T) {
	if !*owned {
		t.Fatal("requires -owned")
	}
	fdb.MustAPIVersion(740)
	db := fdb.MustOpenDatabase("/tmp/fdb.cluster")
	fresh := func(sparse bool) probe {
		return probe{space: space{fmt.Sprintf("delivery/%x/", randBytes()), sparse}, db: db}
	}
	for _, sparse := range []bool{false, true} {
		fresh(sparse).faults(t)
	}
	fresh(true).delayed(t)
	arms := [2]probe{fresh(false), fresh(true)}
	cs := schedule("shard", 4096)
	var middle [2]record
	prev := 0
	for _, depth := range []int{64, 4096} {
		for _, c := range cs[prev:depth] {
			for k, p := range arms {
				r := p.append(t, c)[0]
				if c.id == 16 {
					middle[k] = r
				}
			}
		}
		prev = depth
		var times [2][]time.Duration
		for i := range 102 {
			for j := range 2 {
				k := (i + j) % 2
				start := time.Now()
				got, err := arms[k].read(nil)
				d := time.Since(start)
				if err != nil || got.lag != uint64(depth) || got.after.seen != pageSize || got.scanned != [2]int{pageSize, depth}[k] {
					t.Fatal(got, err)
				}
				if i >= 2 {
					times[k] = append(times[k], d)
				}
			}
		}
		for i, ds := range times {
			slices.Sort(ds)
			t.Logf("depth=%d sparse=%t median=%v p95=%v", depth, arms[i].sparse, ds[49], ds[94])
		}
	}
	// With a backlog, a missing interior key still leaves a full first page.
	for k, p := range arms {
		first, err := p.read(nil)
		if err != nil {
			t.Fatal(err)
		}
		p.change(t, middle[k].key(), nil)
		if _, err := p.read(nil); !errors.Is(err, gap) {
			t.Fatal("Pull advanced across a shifted page", k, err)
		}
		if _, err := p.read(&first); !errors.Is(err, gap) {
			t.Fatal("ACK advanced across a shifted page", k, err)
		}
	}
}
