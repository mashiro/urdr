//go:build densesystem

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

func TestSQLSet(t *testing.T) {
	if os.Getenv("ROLE") != "set-test" {
		t.Skip()
	}
	systemSchema(t)
	db := systemDB(t)
	ctx := t.Context()
	event := func(id string, n int32) batch {
		b := make(batch, 1)
		b[0].ID = id
		b[0].Version = 1
		b[0].Position = "p" + id
		b[0].Event = load.ItemAdded_builder{Sku: "sku", Quantity: n}.CartEvent()
		return b
	}
	a, b, c := event("a", 2), event("b", 3), event("c", 4)
	check := func(events batch, dups int, fail bool) {
		t.Helper()
		n, err := projectSet(ctx, db, "sub", events)
		if (err != nil) != fail || !fail && n != dups {
			t.Fatal(n, err)
		}
	}
	check(a, 0, false)
	check(append(a, b...), 1, false)
	check(append(a, b...), 2, false)
	check(append(c, event("a", 7)...), 0, true)
	check(append(c, c...), 1, false)
	var units, count int
	if err := db.QueryRow(ctx, "SELECT units,(SELECT count(*) FROM receipts) FROM totals WHERE projection='sub'").Scan(&units, &count); err != nil || units != 9 || count != 3 {
		t.Fatal(units, count, err)
	}
	checkStatement(t, db, event)
}

// projectSet pipelines receipt writes and updates the total once per grant.
// The conflict check runs in a new statement so it can see a concurrent winner.
func projectSet(ctx context.Context, db *pgxpool.Pool, name string, events batch) (int, error) {
	var q pgx.Batch
	for _, d := range events {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(d.Event)
		if err != nil {
			return 0, err
		}
		q.Queue(`INSERT INTO receipts VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(projection,position) DO NOTHING`, name, d.Position, d.ID, d.Version, data)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	results := tx.SendBatch(ctx, &q)
	var repeats []int
	var units int64
	for i, d := range events {
		tag, err := results.Exec()
		if err != nil {
			_ = results.Close()
			return 0, err
		}
		if tag.RowsAffected() == 0 {
			repeats = append(repeats, i)
		} else {
			units += int64(d.Event.GetItemAdded().GetQuantity())
		}
	}
	if err := results.Close(); err != nil {
		return 0, err
	}
	for _, i := range repeats {
		var same bool
		err := tx.QueryRow(ctx, `SELECT cart=$3 AND version=$4 AND payload=$5 FROM receipts
 WHERE projection=$1 AND position=$2`, q.QueuedQueries[i].Arguments...).Scan(&same)
		if err != nil {
			return 0, err
		}
		if !same {
			return 0, fmt.Errorf("receipt mismatch at %s", events[i].Position)
		}
	}
	if len(events) > len(repeats) {
		if _, err := tx.Exec(ctx, `INSERT INTO totals VALUES($1,$2)
 ON CONFLICT(projection) DO UPDATE SET units=totals.units+excluded.units`, name, units); err != nil {
			return 0, err
		}
	}
	return len(repeats), tx.Commit(ctx)
}

// checkStatement exercises the fresh path and the conflict fallback on
// the same durable schema as the subscriber.
func checkStatement(t *testing.T, db *pgxpool.Pool, event func(string, int32) batch) {
	t.Helper()
	ctx := t.Context()
	check := func(events batch, want int, fail bool) {
		t.Helper()
		n, err := projectStatement(ctx, db, "statement", events)
		if (err != nil) != fail || (!fail && n != want) {
			t.Fatal(n, err)
		}
	}
	a, b, c := event("a", 2), event("b", 3), event("c", 4)
	check(nil, 0, false)
	check(append(a, b...), 0, false)
	check(append(c, event("a", 7)...), 0, true)
	check(append(a, c...), 1, false)
	d := event("d", 5)
	check(append(d, d...), 1, false)
	alias := event("b", 3)
	alias[0].Position = "elsewhere"
	check(alias, 0, true)
	results := make(chan error, 2)
	for range 2 {
		go func() { _, e := projectStatement(ctx, db, "statement", event("race", 6)); results <- e }()
	}
	for range 2 {
		if e := <-results; e != nil {
			t.Fatal(e)
		}
	}
	var units, count int
	if e := db.QueryRow(ctx, "SELECT units,(SELECT count(*) FROM receipts WHERE projection='statement') FROM totals WHERE projection='statement'").Scan(&units, &count); e != nil || units != 20 || count != 5 {
		t.Fatal(units, count, e)
	}
}

// projectStatement commits a fresh grant in one SQL statement. On a
// duplicate PostgreSQL rolls the statement back, so projectSet can
// verify every repeated receipt and add only the missing events.
func projectStatement(ctx context.Context, db *pgxpool.Pool, name string, events batch) (int, error) {
	if len(events) == 0 {
		return 0, nil
	}
	positions := make([]string, len(events))
	ids := make([]string, len(events))
	versions := make([]uint64, len(events))
	data := make([][]byte, len(events))
	var units int64
	for i, d := range events {
		raw, e := proto.MarshalOptions{Deterministic: true}.Marshal(d.Event)
		if e != nil {
			return 0, e
		}
		positions[i], ids[i], versions[i], data[i] = d.Position, d.ID, d.Version, raw
		units += int64(d.Event.GetItemAdded().GetQuantity())
	}
	_, err := db.Exec(ctx, `WITH added AS (
 INSERT INTO receipts(projection,position,cart,version,payload)
 SELECT $1,r.* FROM unnest($2::text[],$3::text[],$4::bigint[],$5::bytea[]) AS r
 RETURNING 1
 )
 INSERT INTO totals(projection,units)
 SELECT $1,$6::bigint FROM added HAVING count(*)>0
 ON CONFLICT(projection) DO UPDATE SET units=totals.units+excluded.units`, name, positions, ids, versions, data, units)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return projectSet(ctx, db, name, events)
	}
	return 0, err
}
