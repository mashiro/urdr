package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/decision"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/tools/fleet/internal/drive"
)

var errLedger = errors.New("cannot record load attempts")

// A response describes one attempt. Only the independent outcome
// check can resolve an unanswered operation.
func response(err error) string {
	if err == nil {
		return "accepted"
	}
	if decision.Rejected(err) {
		return "rejected"
	}
	if urdr.ReasonOf(err) == urdr.ReasonOverloaded {
		return "overloaded"
	}
	code := connect.CodeOf(err)
	if code == connect.CodeAlreadyExists {
		return "conflict"
	}
	if slices.Contains([]connect.Code{connect.CodeCanceled, connect.CodeDeadlineExceeded, connect.CodeUnavailable, connect.CodeUnknown}, code) {
		return "unanswered"
	}
	return "error"
}

// Save each window after timing it. An interrupted write fails the stage.
// Even slots that never reached a client keep their operation numbers.
func (d *driver) saveAttempts(ctx context.Context, slots []drive.Slot) error {
	_, err := d.db.CopyFrom(ctx, pgx.Identifier{"attempts"}, []string{"stage", "source", "epoch", "cart", "command", "due", "sent", "done", "skipped", "failure", "position", "version", "response"}, pgx.CopyFromSlice(len(slots), func(i int) ([]any, error) {
		s := slots[i]
		kind := s.Response
		if s.Skip {
			kind = "unsent"
		} else if kind == "" {
			kind = "accepted"
		}
		return []any{d.stage, d.source, d.epoch, s.ID, s.CommandID, int64(s.Due), int64(s.Sent), int64(s.Done), s.Skip, s.Err, s.Position, s.Version, kind}, nil
	}))
	if err != nil {
		return errors.Join(errLedger, err)
	}
	return nil
}

func (d *driver) known(ctx context.Context, db *pgxpool.Pool) error {
	rows, err := db.Query(ctx, "SELECT source,epoch,cart,command,skipped,position,version FROM attempts ORDER BY attempt")
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := map[operation]bool{}
	for rows.Next() {
		var src, epoch string
		var op operation
		var e event
		var skipped bool
		if err := rows.Scan(&src, &epoch, &op.cart, &op.command, &skipped, &e.position, &e.version); err != nil {
			return err
		}
		if src != d.source || epoch != d.epoch {
			return errors.New("attempt ledger belongs to another log")
		}
		seen[op] = true
		if skipped {
			continue
		}
		if e.position == "" {
			if _, ok := d.sent[op]; !ok {
				d.open[op] = true
			}
			continue
		}
		e.cart = op.cart
		if prev, ok := d.sent[op]; ok && prev != e {
			return fmt.Errorf("inconsistent answers for %v", op)
		}
		delete(d.open, op)
		d.sent[op] = e
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count := len(seen); count != d.base {
		return fmt.Errorf("attempt ledger has %d slots, expected %d", count, d.base)
	}
	return nil
}

type total struct{ items, units, version uint64 }

func (d *driver) audit(ctx context.Context, db *pgxpool.Pool) (drive.Audit, error) {
	out := drive.Audit{Unconfirmed: len(d.open), Unanswered: d.unanswered}
	if err := d.store.Audit(ctx); err != nil {
		return out, err
	}
	if err := d.checkDecisions(ctx, slices.Collect(maps.Keys(d.sent)), false); err != nil {
		return out, err
	}
	if d.claimants > 0 {
		if err := d.checkClaims(ctx, &out); err != nil {
			return out, err
		}
	}
	expected := make(map[string]event, len(d.sent))
	totals := map[string]total{}
	for _, e := range d.sent {
		if _, ok := expected[e.position]; ok {
			out.Invalid++
		}
		expected[e.position] = e
		t := totals[e.cart]
		t.items++
		t.units += 2
		t.version = max(t.version, e.version)
		totals[e.cart] = t
	}
	rows, err := db.Query(ctx, "SELECT cart,position,version,units,calls FROM receipts")
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var e event
		var units, calls int
		if err := rows.Scan(&e.cart, &e.position, &e.version, &units, &calls); err != nil {
			return out, err
		}
		out.Receipts++
		if expected[e.position] != e || units != 2 || calls < 1 {
			out.Invalid++
			continue
		}
		out.Redelivered += calls - 1
		out.Confirmed++
		delete(expected, e.position)
	}
	if err := rows.Err(); err != nil {
		return out, err
	}
	out.Lost = len(expected)
	rows, err = db.Query(ctx, "SELECT cart,items,units,version FROM totals")
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var got total
		if err := rows.Scan(&id, &got.items, &got.units, &got.version); err != nil {
			return out, err
		}
		if want, ok := totals[id]; !ok || got != want || got.version != got.items {
			out.Invalid++
		}
		delete(totals, id)
	}
	out.Invalid += len(totals)
	return out, rows.Err()
}

// checkDecisions reads the exact outcome keys in bounded batches. A missing
// answer stays open until a decision appears. Never resubmit to resolve it.
func (d *driver) checkDecisions(ctx context.Context, ops []operation, resolve bool) error {
	for batch := range slices.Chunk(ops, 128) {
		samples := make([]foundationdb.PlacementSample, len(batch))
		for i, op := range batch {
			samples[i] = foundationdb.PlacementSample{Ref: store.StreamRef{Type: "cart", ID: op.cart}, CommandID: "app/" + op.command}
		}
		records, err := d.store.DecisionEvents(ctx, samples)
		if err != nil {
			return err
		}
		if len(records) != len(batch) {
			return errors.New("incomplete decision page")
		}
		for i, op := range batch {
			r := records[i]
			if d.conflicts[op] {
				if r != nil {
					return fmt.Errorf("conflicting request committed: %v", op)
				}
				continue
			}
			if r == nil && resolve {
				continue
			}
			payload := new(load.CartEvent)
			if r == nil || r.GetPosition() == "" || r.GetStreamType() != "cart" || r.GetStreamId() != op.cart || proto.Unmarshal(r.GetEvent().GetData(), payload) != nil || payload.GetItemAdded().GetQuantity() != 2 || payload.GetItemAdded().GetSku() != "sku" {
				return fmt.Errorf("missing or incorrect event for %v", op)
			}
			got := event{op.cart, r.GetPosition(), r.GetVersion()}
			if resolve {
				d.sent[op] = got
				delete(d.open, op)
				d.unanswered++
			} else if d.sent[op] != got {
				return fmt.Errorf("decision differs from the answer for %v", op)
			}
		}
	}
	return nil
}

// checkClaims compares the winners with the unique index and rules out
// any decision for an attempt that reported a collision.
func (d *driver) checkClaims(ctx context.Context, out *drive.Audit) error {
	owners := map[string]string{}
	for op := range d.conflicts {
		owners[claimValue(op.cart, d.claimants)] = ""
	}
	for op := range d.sent {
		value := claimValue(op.cart, d.claimants)
		if value == "" {
			continue
		}
		if owners[value] != "" {
			return fmt.Errorf("two winners for %s", value)
		}
		owners[value] = op.cart
	}
	if err := d.checkDecisions(ctx, slices.Collect(maps.Keys(d.conflicts)), false); err != nil {
		return err
	}
	out.Conflicts = len(d.conflicts)
	out.ClaimValues = len(owners)
	for value, want := range owners {
		if want == "" {
			return fmt.Errorf("no winner for %s", value)
		}
		owner, ok, err := d.claims.LookupStream(ctx, value)
		if err != nil {
			return err
		}
		if !ok || owner.Type != "cart" || owner.ID != want {
			return fmt.Errorf("claim %s belongs to %v, expected %s", value, owner, want)
		}
	}
	return nil
}
