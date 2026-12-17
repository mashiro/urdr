package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

// project commits fresh effects with receipts. A repeated position must
// identify exactly the same cart transition, including its payload.
func project(ctx context.Context, db *pgxpool.Pool, name string, events batch) (int, error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	duplicates := 0
	for _, d := range events {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(d.Event)
		if err != nil {
			return 0, err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO receipts VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(projection,position) DO NOTHING`, name, d.Position, d.ID, d.Version, data)
		if err != nil {
			return 0, err
		}
		if tag.RowsAffected() == 0 {
			var same bool
			err = tx.QueryRow(ctx, `SELECT cart=$3 AND version=$4 AND payload=$5 FROM receipts
 WHERE projection=$1 AND position=$2`, name, d.Position, d.ID, d.Version, data).Scan(&same)
			if err != nil {
				return 0, err
			}
			if !same {
				return 0, fmt.Errorf("receipt mismatch at %s", d.Position)
			}
			duplicates++
			continue
		}
		if _, err = tx.Exec(ctx, `INSERT INTO totals VALUES($1,$2)
 ON CONFLICT(projection) DO UPDATE SET units=totals.units+excluded.units`, name, d.Event.GetItemAdded().GetQuantity()); err != nil {
			return 0, err
		}
	}
	return duplicates, tx.Commit(ctx)
}
