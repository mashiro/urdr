package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

type receipt struct {
	pos, cart string
	version   uint64
	sku       string
	quantity  int32
}

func matchReceipt(pending map[string]receipt, got receipt) error {
	want, ok := pending[got.pos]
	if !ok || want != got {
		return fmt.Errorf("receipt mismatch or duplicate: got %+v expected %+v", got, want)
	}
	delete(pending, got.pos)
	return nil
}

// scanRange consumes only successful transactions, including the final empty page.
func scanRange(t *testing.T, db fdb.Transactor, prefix fdb.Key, visit func(fdb.KeyValue)) {
	t.Helper()
	span, err := fdb.PrefixRange(prefix)
	if err != nil {
		t.Fatal(err)
	}
	for {
		result, err := db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			return tx.GetRange(span, fdb.RangeOptions{Limit: 128}).GetSliceOrPanic(), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		rows := result.([]fdb.KeyValue)
		if len(rows) == 0 {
			return
		}
		for _, row := range rows {
			visit(row)
		}
		span.Begin = fdb.Key(append(bytes.Clone(rows[len(rows)-1].Key), 0))
	}
}

// boundary returns the feed tail and acknowledged stamp from one read version.
func boundary(t *testing.T, db fdb.Transactor) [2]string {
	t.Helper()
	result, err := db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		rows := tx.GetRange(fdb.KeyRange{Begin: fdb.Key("L"), End: fdb.Key("M")}, fdb.RangeOptions{Reverse: true, Limit: 1}).GetSliceOrPanic()
		if len(rows) != 1 || len(rows[0].Key) != 11 {
			return nil, fmt.Errorf("missing or malformed feed tail")
		}
		return [2]string{string(rows[0].Key[1:]), string(tx.Get(progress).MustGet())}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return result.([2]string)
}

func drain(t *testing.T, db fdb.Transactor) string {
	deadline := time.Now().Add(15 * time.Second)
	for {
		b := boundary(t, db)
		if !time.Now().Before(deadline) {
			t.Fatalf("drain timeout tail=%x cursor=%x", b[0], b[1])
		}
		if b[0] == b[1] {
			return b[0]
		}
		time.Sleep(100 * time.Millisecond)
	}
}

type auditRow struct {
	Kind           byte
	Key, Value     []byte
	Pos, Cart, SKU string
	Version        uint64
	Quantity       int32
}

type comparison struct {
	pending                  map[string]receipt
	histories                map[string][]byte
	outcomes                 map[string]string
	heads                    map[string]uint64
	totals                   map[string]int64
	count, rejected, streams int
	units                    int64
	last                     string
}

func newComparison() *comparison {
	return &comparison{pending: make(map[string]receipt), histories: make(map[string][]byte), outcomes: make(map[string]string), heads: make(map[string]uint64), totals: make(map[string]int64)}
}

func (c *comparison) accept(row auditRow) error {
	switch row.Kind {
	case 'L':
		stamp := row.Key[1:]
		rec := new(v.ClusterRecord)
		if len(stamp) != 10 || string(stamp) <= c.last || proto.Unmarshal(row.Value, rec) != nil {
			return fmt.Errorf("invalid feed record")
		}
		c.last = string(stamp)
		id, n := rec.GetStreamId(), rec.GetVersion()
		if id == "" || n != c.heads[id]+1 {
			return fmt.Errorf("feed sequence %q version %d after %d", id, n, c.heads[id])
		}
		if n == 1 {
			c.streams++
		}
		c.heads[id] = n
		pos := position(id, n, stamp)
		event := new(load.CartEvent)
		if err := proto.Unmarshal(rec.GetEvent().GetData(), event); err != nil {
			return err
		}
		item := event.GetItemAdded()
		if item == nil && event.GetCreated() == nil {
			return fmt.Errorf("unknown cart event")
		}
		r := receipt{pos, id, n, item.GetSku(), item.GetQuantity()}
		if r.sku != "" {
			c.totals[r.sku] += int64(r.quantity)
			if len(c.totals) > skuLimit {
				return fmt.Errorf("too many SKUs")
			}
			c.units += int64(r.quantity)
		}
		c.pending[pos] = r
		c.histories[string(history(id, n))] = append(bytes.Clone(stamp), row.Value...)
		c.outcomes[c.last] = pos
		c.count++
	case 'e':
		key := string(row.Key)
		want, ok := c.histories[key]
		if !ok || !bytes.Equal(want, row.Value) {
			return fmt.Errorf("history mismatch %x", row.Key)
		}
		delete(c.histories, key)
	case 'h':
		key, err := tuple.Unpack(row.Key)
		if err != nil || len(key) != 2 || len(row.Value) != 8 {
			return fmt.Errorf("invalid head")
		}
		id, ok := key[1].(string)
		if !ok || c.heads[id] == 0 || c.heads[id] != version(row.Value) {
			return fmt.Errorf("head mismatch %q", id)
		}
		delete(c.heads, id)
	case 'o':
		key, err := tuple.Unpack(row.Key)
		if err != nil || len(key) != 3 || len(row.Value) < 42 {
			return fmt.Errorf("invalid outcome")
		}
		id, _ := key[1].(string)
		cmd, _ := key[2].(string)
		// The original request fingerprint is absent from the feed.
		out := new(v.CommitDecisionResponse)
		if proto.Unmarshal(row.Value[42:], out) != nil || id == "" || cmd == "" {
			return fmt.Errorf("invalid decision")
		}
		stamp := string(row.Value[:10])
		if len(out.GetRejection()) != 0 {
			c.rejected++
			return nil
		}
		pos := position(id, out.GetVersion(), row.Value[:10])
		if c.outcomes[stamp] != pos || c.pending[pos].cart != id {
			return fmt.Errorf("outcome mismatch %q %x", id, stamp)
		}
		delete(c.outcomes, stamp)

	case 'r':
		return matchReceipt(c.pending, receipt{row.Pos, row.Cart, row.Version, row.SKU, row.Quantity})
	default:
		return fmt.Errorf("unknown row kind")
	}
	return nil
}

func (c *comparison) finish() error {
	if len(c.histories)+len(c.heads)+len(c.outcomes)+len(c.pending) != 0 {
		return fmt.Errorf("missing history=%d heads=%d outcomes=%d receipts=%d", len(c.histories), len(c.heads), len(c.outcomes), len(c.pending))
	}
	return nil
}

func TestLocalDurable(t *testing.T) {
	if os.Getenv("LOCAL_DURABLE") != "1" {
		t.Skip("requires a stopped workload on the isolated network")
	}
	db := openService().db
	tail := drain(t, db)
	p := newPartitions(t)
	for _, kind := range []byte{'L', 'e', 'h', 'o'} {
		prefix := fdb.Key{kind}
		if kind != 'L' {
			prefix = tuple.Tuple{string(kind)}.Pack()
		}
		scanRange(t, db, prefix, func(row fdb.KeyValue) {
			if err := p.add(auditRow{Kind: kind, Key: row.Key, Value: row.Value}); err != nil {
				t.Fatal(err)
			}
		})
	}
	if p.last != tail {
		t.Fatal("feed moved during scan")
	}
	totals := readSQL(t, p, hex.EncodeToString([]byte(tail)))
	c, err := p.compare(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.checkTotals(totals); err != nil {
		t.Fatal(err)
	}
	t.Logf("feed=%d streams=%d units=%d tail=%x partitions=%d scratch=%d", c.count, c.streams, c.units, tail, p.used, scratchLimit-p.remaining)
	if boundary(t, db) != [2]string{tail, tail} {
		t.Fatal("feed or cursor moved during audit")
	}
	t.Logf("rejections=%d", c.rejected)
	fmt.Printf("durable OK events=%d\n", c.count)
}

func readSQL(t *testing.T, p *partitions, tail string) map[string]int64 {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, "postgres://postgres@pg/postgres?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	totals := make(map[string]int64)
	rows, err := tx.Query(ctx, "select position,cart,version,sku,quantity from receipts")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		r := auditRow{Kind: 'r'}
		if err := rows.Scan(&r.Pos, &r.Cart, &r.Version, &r.SKU, &r.Quantity); err != nil {
			t.Fatal(err)
		}
		if err := p.add(r); err != nil {
			t.Fatal(err)
		}
	}
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	rows, err = tx.Query(ctx, "select sku,items from totals")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var sku string
		var items int64
		if err := rows.Scan(&sku, &items); err != nil {
			t.Fatal(err)
		}
		if _, ok := totals[sku]; ok || len(totals) >= skuLimit {
			t.Fatal("duplicate or excess SQL totals")
		}
		totals[sku] = items
	}
	if rows.Err() != nil {
		t.Fatal(rows.Err())
	}
	var ok bool
	err = tx.QueryRow(ctx, "select count(*)=1 and bool_and(id=1 and stamp=$1 and received=$2) from progress", tail, p.events).Scan(&ok)
	if err != nil || !ok {
		t.Fatalf("progress mismatch expected %s %d error=%v", tail, p.events, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return totals
}

func (c *comparison) checkTotals(totals map[string]int64) error {
	for sku, items := range totals {
		if want, ok := c.totals[sku]; !ok || items != want {
			return fmt.Errorf("total mismatch %q got %d want %d", sku, items, want)
		}
		delete(c.totals, sku)
	}
	if len(c.totals) != 0 {
		return fmt.Errorf("missing totals=%d", len(c.totals))
	}

	return nil
}
