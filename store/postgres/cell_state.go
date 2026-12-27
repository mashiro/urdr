package postgres

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

type stateReader interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func readState(ctx context.Context, db stateReader, j int32, keys []string) (map[string]*v.StateEntry, error) {
	rows, err := db.Query(ctx, "SELECT key,version,value FROM urdr_cell_state WHERE shard=$1 AND key=ANY($2::text[])", j, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]*v.StateEntry{}
	for rows.Next() {
		var e v.StateEntry_builder
		if err := rows.Scan(&e.Key, &e.Version, &e.Value); err != nil {
			return nil, err
		}
		out[e.Key] = e.Build()
	}
	return out, rows.Err()
}

func (c *cell) GetState(ctx context.Context, r *v.GetStateRequest) (*v.GetStateResponse, error) {
	if err := cellstate.Validate(c.Shards(), r.GetShard(), r.GetKeys()...); err != nil {
		return nil, err
	}
	var marker *v.StateEntry
	var curr map[string]*v.StateEntry
	var err error
	if name := r.GetSubscriber(); name != "" {
		err = c.db.runTx(ctx, func(tx pgx.Tx) error {
			k := cellstate.GenerationKey(name)
			ms, e := readState(ctx, tx, 0, []string{k})
			if e != nil {
				return e
			}
			marker = ms[k]
			curr, e = readState(ctx, tx, r.GetShard(), r.GetKeys())
			return e
		})
	} else {
		curr, err = readState(ctx, current{c.db}, r.GetShard(), r.GetKeys())
	}
	if err != nil {
		return nil, storageError(err)
	}
	return cellstate.Snapshot(cellstate.Entries(r.GetKeys(), curr), marker, c.Restored())
}

func (c *cell) ScanState(ctx context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	if err := cellstate.Validate(c.Shards(), r.GetShard()); err != nil {
		return nil, err
	}
	if r.GetLimit() == 0 {
		return &v.ScanStateResponse{}, c.inEpoch(ctx)
	}
	entries, err := scanState(ctx, c.db.pool, " AND "+c.db.inEpoch(), r.GetShard(), r.GetPrefix(), r.GetAfter(), int(r.GetLimit()))
	if err != nil {
		return nil, storageError(err)
	}
	return v.ScanStateResponse_builder{Entries: entries}.Build(), nil
}

// scanState reads a page under a further condition.
func scanState(ctx context.Context, db stateReader, and string, j int32, prefix, after string, limit int) ([]*v.StateEntry, error) {
	f := store.StreamFilter{Prefix: prefix, After: after}
	from, _, to := f.Bounds()
	rows, err := db.Query(ctx, `SELECT key,version,value FROM urdr_cell_state
 WHERE shard=$1 AND key>=$2 AND key>$3 AND ($4::text='' OR key<$4)`+and+` ORDER BY key LIMIT $5`, j, from, after, to, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*v.StateEntry
	for rows.Next() {
		var e v.StateEntry_builder
		if err := rows.Scan(&e.Key, &e.Version, &e.Value); err != nil {
			return nil, err
		}
		out = append(out, e.Build())
	}
	return out, rows.Err()
}

func (c *cell) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	if err := cellstate.CheckApply(c.Shards(), r); err != nil {
		return nil, err
	}
	if err := emission.CheckState(c.Epoch(), r); err != nil {
		return nil, err
	}
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		return c.db.applyState(ctx, tx, r)
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return &v.ApplyStateResponse{}, nil
}

// instant is null for the zero time.
func instant(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func (s *database) applyState(ctx context.Context, tx pgx.Tx, r *v.ApplyStateRequest) error {
	j, keys := r.GetShard(), cellstate.Keys(r)
	curr, err := readState(ctx, tx, j, keys)
	if err != nil {
		return err
	}
	next, err := cellstate.Update(curr, r)
	if err != nil {
		return err
	}
	changes, err := cellstate.DeliveryChanges(curr, next)
	if err != nil {
		return err
	}
	if name := r.GetSubscriber(); name != "" {
		keys := cellstate.SubscriberKeys(name)
		control, err := readState(ctx, tx, 0, keys)
		if err != nil {
			return err
		}
		owners := func() ([]cellstate.Owner, error) {
			owners, _, err := readOwners(ctx, tx, name)
			return owners, err
		}
		if err := cellstate.CheckSubscriber(control[keys[0]], control[keys[1]], r, s.restored(), owners, curr, changes); err != nil {
			return err
		}
	}
	batch := new(pgx.Batch)
	// Touch the lane even for a replacement with unchanged counts. A
	// concurrent grant must serialize with every manual skip and failure.
	// A deletion changes the lanes of several subscribers. Another one on the
	// same shard must take them in the same order.
	for _, name := range slices.Sorted(maps.Keys(changes)) {
		if err := s.changeLane(ctx, tx, batch, name, j, changes[name]); err != nil {
			return err
		}
	}
	for _, k := range keys {
		e := next[k]
		if e == nil {
			batch.Queue("DELETE FROM urdr_cell_state WHERE shard=$1 AND key=$2", j, k)
			continue
		}
		if event, ok := s.stepEvent(k); ok && int32(event.shard) == j {
			// A worker can record a step after the deletion of the event, and
			// nothing would clean it up. The reads of both transactions keep
			// a step from committing beside the deletion.
			batch.Queue(`INSERT INTO urdr_cell_state(shard,key,version,value) SELECT $1,$2,$3,$4
 WHERE EXISTS (SELECT 1 FROM urdr_events WHERE shard=$1 AND seq=$5)
 ON CONFLICT(shard,key) DO UPDATE SET version=excluded.version,value=excluded.value`, j, k, e.GetVersion(), e.GetValue(), int64(event.seq))
		} else {
			batch.Queue(`INSERT INTO urdr_cell_state(shard,key,version,value) VALUES($1,$2,$3,$4)
 ON CONFLICT(shard,key) DO UPDATE SET version=excluded.version,value=excluded.value`, j, k, e.GetVersion(), e.GetValue())
		}
	}
	return tx.SendBatch(ctx, batch).Close()
}

// changeLane locks the lane and queues its change with that of the index.
func (s *database) changeLane(ctx context.Context, tx pgx.Tx, batch *pgx.Batch, name string, j int32, delta cellstate.DeliveryChange) error {
	if !delta.Known {
		if _, err := tx.Exec(ctx, seedLane, name, cellstate.GenerationKey(name), s.restored()); err != nil {
			return err
		}
	}
	var l cellstate.Lane
	var blocked, full *time.Time
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT pending_effects,failed,blocked_until,blocked_needs,parked,needs,park_limit,full_since,clock_timestamp()
 FROM urdr_grants WHERE name=$1 AND shard=$2 FOR UPDATE`, name, j).Scan(&l.Effects, &l.Failed, &blocked, &l.BlockedNeeds, &l.Parked, &l.Needs, &l.ParkLimit, &full, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		// Only a lane that was lost leaves failures without one. The next
		// start clears them.
		return connect.Errorf(connect.CodeFailedPrecondition, "subscriber %q has no position on shard %d: start it again", name, j)
	}
	if err != nil {
		return err
	}
	if blocked != nil {
		l.BlockedUntil = *blocked
	}
	if full != nil {
		l.FullSince = *full
	}
	if effects, open := l.Effects.GiveUp(delta.ActionSkip); open {
		markers, err := scanState(ctx, tx, "", j, cellstate.SendMarkers(delta.ActionSkip), "", math.MaxInt32)
		if err != nil {
			return err
		}
		gone, err := cellstate.GivenUp(name, markers)
		if err != nil {
			return err
		}
		batch.Queue("DELETE FROM urdr_cell_state WHERE shard=$1 AND key=ANY($2::text[])", j, gone)
		batch.Queue("UPDATE urdr_grants SET pending_effects=$3 WHERE name=$1 AND shard=$2", name, j, effects)
	}
	if len(delta.Damaged) > 0 {
		slots, err := allWaits(ctx, tx, j, name)
		if err != nil {
			return err
		}
		delta.Repair(slices.DeleteFunc(slots, func(s cellstate.Slot) bool { return !s.Has(delta.Damaged) }))
	}
	l = delta.Apply(l, now)
	for _, c := range []struct {
		slots []cellstate.Slot
		query string
	}{
		{delta.Drop, `DELETE FROM urdr_waits WHERE shard=$1 AND name=$2 AND grp=$3 AND generation=$4 AND at=$5 AND stream_type=$6 AND stream_id=$7`},
		{delta.Add, `INSERT INTO urdr_waits(shard,name,grp,generation,at,stream_type,stream_id) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING`},
	} {
		for _, w := range c.slots {
			batch.Queue(c.query, j, name, w.Group, int64(w.Generation), w.At, w.Stream.Type, w.Stream.ID)
		}
	}
	revoke, retry := "", ""
	if delta.Revoke {
		revoke = `,grant_id=NULL,end_seq=NULL,issued_at=NULL,expires_at=NULL,catch_up=NULL`
	}
	if delta.Reindex() {
		retry = `,retry_at=` + firstRetry
	}
	needs := l.Needs
	if needs == nil {
		needs = map[string]int{}
	}
	batch.Queue(`UPDATE urdr_grants g SET failed=$3,blocked_until=$4,blocked_needs=$5,parked=$6,needs=$7,full_since=$8`+revoke+retry+`
 WHERE name=$1 AND shard=$2`, name, j, l.Failed, instant(l.BlockedUntil), l.BlockedNeeds, l.Parked, needs, instant(l.FullSince))
	return nil
}
