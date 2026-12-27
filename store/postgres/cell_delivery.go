package postgres

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/restore"
)

// marked reads a field of a subscriber's marker with the given key, or takes the
// given default. As a subselect without a row of the query it is evaluated only
// for a lane that is missing.
func marked(field, key, unmarked string) string {
	return `coalesce((SELECT ` + field + ` FROM urdr_cell_state WHERE shard=0 AND key=` + key + `),` + unmarked + `)`
}

// These are the fields of cellstate.Marker.
const (
	pausedField  = `(convert_from(value,'UTF8')::jsonb->>'Paused')::boolean`
	versionField = `(convert_from(value,'UTF8')::jsonb->>'HandlerVersion')::int8`
)

// markedColumns are what every lane of a subscriber has from its marker.
const markedColumns = `epoch,handler_version,paused`

// markedLane is the values of markedColumns for a lane that is missing.
func markedLane(key, epoch, version, paused string) string {
	return marked("version", key, epoch) + `,` + marked(versionField, key, version) + `,` + marked(pausedField, key, paused)
}

// seedLane leaves the first position to StartSubscriber or the first grant.
var seedLane = `INSERT INTO urdr_grants(name,shard,unstarted,` + markedColumns + `)
 SELECT $1,shard,true,` + markedLane("$2", "0", "0", "$3") + ` FROM urdr_shards
 WHERE NOT EXISTS (SELECT FROM urdr_grants WHERE name=$1)
 ORDER BY shard ON CONFLICT DO NOTHING`

// createLanes adds the lanes that a subscriber does not have on some shard.
// Without a marker the other lanes say what the new ones have.
var createLanes = `WITH others AS (
 SELECT max(epoch) AS epoch,max(handler_version) AS version,bool_or(paused) AS paused,bool_or(frozen) AS frozen FROM urdr_grants WHERE name=$1
)
INSERT INTO urdr_grants(name,shard,unstarted,frozen,` + markedColumns + `)
 SELECT $1,s.shard,true,coalesce(o.frozen,false),` + markedLane("$2", "o.epoch,0", "o.version,0", "o.paused,$3") + ` FROM urdr_shards s CROSS JOIN others o
 WHERE NOT EXISTS (SELECT FROM urdr_grants g WHERE g.name=$1 AND g.shard=s.shard)
 ORDER BY s.shard ON CONFLICT DO NOTHING`

// clearDelivery deletes the failures, parked streams and inherited streams of a
// subscriber on some shards.
const clearDelivery = `DELETE FROM urdr_cell_state s USING unnest($1::int2[]) c(shard), unnest($2::text[]) k(key)
 WHERE s.shard=c.shard AND (s.key=k.key OR s.key>k.key||'/' AND s.key<k.key||'0')` // '0' follows the slash.

func (s *database) createLanes(ctx context.Context, tx pgx.Tx, name string) error {
	_, err := tx.Exec(ctx, createLanes, name, cellstate.GenerationKey(name), s.restored())
	return err
}

// clearLanes deletes what the lanes of a subscriber leave behind. Steps stay,
// because their effects took place.
func clearLanes(ctx context.Context, tx pgx.Tx, shards []int16, name string) error {
	if _, err := tx.Exec(ctx, clearDelivery, shards, []string{cellstate.Failing(name), strings.TrimSuffix(cellstate.InheritedRoot(name), "/")}); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM urdr_waits WHERE shard=ANY($1::int2[]) AND name=$2`, shards, name)
	return err
}

// pullLane reads the contract and the handler version of a subscriber, and
// whether it has any lane, the version of the emission contract, and whether anything
// waits for a worker that knows an event.
const pullLane = `SELECT count(*)>0,coalesce(max(handler_version),0),
 coalesce(max(contract_id) FILTER (WHERE shard=0),''),(SELECT version FROM urdr_emission WHERE shard=0),
 count(*) FILTER (WHERE needs<>'{}' OR blocked_needs<>'')>0 FROM urdr_grants WHERE name=$1`

// unmetNeeds lists the events that lanes wait for and that the worker does not name.
const unmetNeeds = `SELECT array(SELECT DISTINCT n FROM urdr_grants g CROSS JOIN LATERAL (
 SELECT jsonb_object_keys(g.needs) UNION ALL SELECT g.blocked_needs) w(n) WHERE g.name=$1 AND n<>'' AND n<>ALL($2::text[]) ORDER BY n)`

// These are cellstate.Lane.Ready. $2 are the events that the worker knows.
const (
	due       = `(g.parked>0 AND (coalesce(g.retry_at<=clock_timestamp(),false) OR g.needs ?| $2::text[]))`
	unblocked = `(g.blocked_needs=ANY($2::text[]) OR coalesce(g.blocked_until<=clock_timestamp(),g.blocked_needs=''))`
)

// Lock only the candidate subscriber lane. Appends never wait for a handler
// and multiple workers can lease distinct shards of the same subscription. A
// lane with a limit reaches no further, and gets nothing if it is beyond it.
const claimLane = `
WITH candidate AS (
 SELECT g.shard, g.checkpoint, g.unstarted, least(r.seq,g.checkpoint+256) AS stop, r.seq AS head, g.epoch, g.failed, g.parked, g.needs,
 ` + due + ` AS retry,
 g.checkpoint<r.seq AND ` + unblocked + ` AS fresh, g.shard_turn
 FROM urdr_grants g JOIN urdr_shards s USING(shard) CROSS JOIN LATERAL (SELECT least(s.seq,g.limit_seq) AS seq) r
 WHERE g.name=$1 AND NOT g.paused AND NOT g.frozen AND coalesce(g.checkpoint<=g.limit_seq,true)
 AND (g.checkpoint<r.seq AND ` + unblocked + ` OR ` + due + `)
 AND (g.grant_id IS NULL OR g.expires_at<=clock_timestamp())
 ORDER BY g.issued_at NULLS FIRST,g.shard
 LIMIT 1 FOR UPDATE OF g SKIP LOCKED
)
SELECT e.shard, e.seq, e.stream_type, e.stream_id, e.version, e.event_case, e.data, e.recorded_at,
 e.command, e.run_id, e.caused_by, e.correlation_id, e.actor, e.trace_parent, coalesce(e.stored_at,e.recorded_at), e.epoch,
 c.shard, c.stop, c.unstarted, c.epoch, c.failed, c.parked, c.needs, c.retry AND NOT (c.fresh AND c.shard_turn), c.checkpoint, c.head, clock_timestamp()
FROM candidate c LEFT JOIN urdr_events e ON NOT (c.retry AND NOT (c.fresh AND c.shard_turn)) AND e.shard=c.shard AND e.seq>c.checkpoint AND e.seq<=c.stop
ORDER BY e.seq`

// The left join returns one empty row when all events have been deleted.
// Capture the locked lane even then, so we can advance past those holes.
type grantRow struct {
	pgx.Rows
	shard      int16
	stop       uint64
	unstarted  bool
	epoch      uint64
	failed     bool
	parked     int
	needs      map[string]int
	retry      bool
	checkpoint uint64
	head       uint64
	now        time.Time
}

func (r *grantRow) Scan(fields ...any) error {
	if r.RawValues()[0] == nil {
		clear(fields)
	}
	return r.Rows.Scan(append(fields, &r.shard, &r.stop, &r.unstarted, &r.epoch, &r.failed, &r.parked, &r.needs, &r.retry, &r.checkpoint, &r.head, &r.now)...)
}

// startLanes starts every shard with the subscriber's first grant, so that
// deletion protects the unread events of all of them. It runs without the
// claimed lane's lock and locks in shard order, as StartSubscriber does.
const startLanes = `WITH lanes AS (
 SELECT shard FROM urdr_grants WHERE name=$1 AND unstarted ORDER BY shard FOR UPDATE
)
UPDATE urdr_grants g SET unstarted=false FROM lanes l WHERE g.name=$1 AND g.shard=l.shard AND ` + currentEpoch + `=$2`

func (c *cell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	d, started, err := c.pullDelivery(ctx, r)
	if err == nil && !started {
		if _, err := c.db.pool.Exec(ctx, startLanes, r.GetSubscriber(), c.Epoch()); err != nil {
			return nil, storageError(err)
		}
		d, _, err = c.pullDelivery(ctx, r)
	}
	return d, err
}

// pullDelivery claims nothing when the lane to claim has not started. It
// commits then, to keep the lanes it created for startLanes.
func (c *cell) pullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (d *v.PullDeliveryResponse, started bool, err error) {
	for range 8 {
		var again bool
		if d, started, again, err = c.tryPull(ctx, r); !again {
			break
		}
	}
	return d, started, err
}

// tryPull asks for another call when it changed a lane without a grant, because
// the next events belong to parked streams or none of those is due.
func (c *cell) tryPull(ctx context.Context, r *v.PullDeliveryRequest) (d *v.PullDeliveryResponse, started, again bool, err error) {
	name := r.GetSubscriber()
	if !validName(name) || r.GetRequestId() != "" && !validName(r.GetRequestId()) {
		return nil, false, false, invalidCellRequest()
	}
	err = c.db.runTx(ctx, func(tx pgx.Tx) error {
		started, again = true, false
		d = v.PullDeliveryResponse_builder{Grant: &v.PullResponse{}}.Build()
		var version uint64
		var contract string
		var permitted *int64
		var known, needs bool
		if err := tx.QueryRow(ctx, pullLane, name).Scan(&known, &version, &contract, &permitted, &needs); err != nil {
			return err
		}
		if permitted == nil {
			return errNoControl
		}
		if err := emission.CheckVersion(c.Epoch(), uint64(*permitted), r.GetEmission()); err != nil {
			return err
		}
		if !known {
			if err := c.db.createLanes(ctx, tx, name); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, pullLane, name).Scan(&known, &version, &contract, &permitted, &needs); err != nil {
				return err
			}
		}
		if contract == "" && r.GetContractId() != "" {
			// No other release has the group. Its lane can be lost.
			if err := c.checkLanes(ctx, tx, name); err != nil {
				return err
			}
		}
		if version != r.GetHandlerVersion() || contract != r.GetContractId() {
			d.SetSuperseded(true)
			return nil
		}
		knows := r.GetKnows()
		if knows == nil {
			knows = []string{} // Not null.
		}
		var unmet []string
		if needs {
			if err := tx.QueryRow(ctx, unmetNeeds, name, knows).Scan(&unmet); err != nil {
				return err
			}
		}
		defer func() {
			if d != nil {
				d.SetNeeds(unmet)
			}
		}()
		rows, err := tx.Query(ctx, claimLane, name, knows)
		if err != nil {
			return err
		}
		defer rows.Close()
		lane := grantRow{Rows: rows}
		var records []*v.ClusterRecord
		var budget cellatomic.PageBudget
		for rows.Next() {
			rec, err := c.db.scanRecord(&lane)
			if err != nil {
				return err
			}
			if rec.Seq == 0 {
				break
			}
			e := c.clusterRecord(rec)
			if !budget.Add(e) {
				lane.stop = rec.Seq - 1
				break
			}
			records = append(records, e)
		}
		rows.Close()
		if err := rows.Err(); err != nil || lane.stop == 0 {
			return err
		}
		if lane.unstarted {
			started = false
			return nil
		}
		j := lane.shard
		if lane.retry {
			granted, err := c.pullParked(ctx, tx, r, lane)
			if err != nil {
				return err
			}
			if granted != nil {
				d = granted
				return nil
			}
			// A resume has made the lane due, or a stream was deleted.
			again = true
			_, err = tx.Exec(ctx, `UPDATE urdr_grants g SET retry_at=`+firstRetry+` WHERE name=$1 AND shard=$2`, name, j)
			return err
		}
		if lane.parked > 0 {
			parks, err := readParks(ctx, tx, j, name, cellstate.PageStreams(records))
			if err != nil {
				return err
			}
			records = slices.DeleteFunc(records, parks.Holds)
		}
		if len(records) == 0 {
			again = lane.parked > 0 && lane.stop < lane.head
			if _, err := tx.Exec(ctx, `UPDATE urdr_grants SET checkpoint=$3,grant_id=NULL,end_seq=NULL,expires_at=NULL,shard_turn=false,catch_up=NULL,
 park_limit=$4,full_since=`+fullSince+` WHERE name=$1 AND shard=$2`, name, j, lane.stop, r.GetMaxParked()); err != nil || !lane.failed {
				return err
			}
			entries, err := readState(ctx, tx, int32(j), []string{cellstate.Failing(name)})
			if err != nil {
				return err
			}
			changes, err := cellstate.Passed(name, lane.now, entries[cellstate.Failing(name)], c.eventReader(ctx, tx, j, lane.checkpoint, lane.stop))
			if err != nil || len(changes) == 0 {
				return err
			}
			return c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
		}
		// Store the byte-limited end once, while holding the original lane lock.
		var id string
		var epoch uint64
		var failed bool
		var pending cellstate.PendingEffects
		err = tx.QueryRow(ctx, `UPDATE urdr_grants SET grant_id=coalesce(nullif($5,''),gen_random_uuid()::text),
 issued_at=clock_timestamp(), expires_at=clock_timestamp()+interval '10 seconds',end_seq=$3,shard_turn=false,catch_up=NULL,
 park_limit=$4,full_since=`+fullSince+`
 WHERE name=$1 AND shard=$2 RETURNING grant_id,epoch,failed,pending_effects`, name, j, lane.stop, r.GetMaxParked(), r.GetRequestId()).Scan(&id, &epoch, &failed, &pending)
		if err != nil {
			return err
		}
		grant := v.PullResponse_builder{GrantId: id, Records: records}.Build()
		var entries map[string]*v.StateEntry
		if failed {
			if entries, err = readState(ctx, tx, int32(j), []string{cellstate.Failing(name)}); err != nil {
				return err
			}
		}
		d, err = cellstate.Delivery(grant, epoch, slices.Collect(maps.Values(entries)), pending)
		if err != nil {
			return err
		}
		d.SetParkRoom(cellstate.Room(r.GetMaxParked(), cellstate.Lane{Parked: lane.parked, Needs: lane.needs}.Counted()))
		return nil
	})
	if err != nil {
		if connect.CodeOf(err) == connect.CodeDataLoss || emission.IsChanged(err) {
			return nil, false, false, err
		}
		return nil, false, false, storageError(err)
	}
	return d, started, again, nil
}

// updateGrant runs an update that ends in its WHERE clause, in the current epoch.
func (c *cell) updateGrant(ctx context.Context, query, name, id string, args ...any) error {
	if !validName(name) || !validName(id) {
		return invalidCellRequest()
	}
	result, err := c.db.pool.Exec(ctx, query+" AND "+c.db.inEpoch(), append([]any{name, id}, args...)...)
	if err != nil {
		return storageError(err)
	}
	if result.RowsAffected() != 1 {
		return connect.NewError(connect.CodeAborted, "stale or expired grant")
	}
	return nil
}

const currentGrant = ` WHERE name=$1 AND grant_id=$2 AND expires_at>clock_timestamp()`

func (c *cell) RenewGrant(ctx context.Context, r *v.RenewGrantRequest) (*v.RenewGrantResponse, error) {
	err := c.updateGrant(ctx, `UPDATE urdr_grants SET expires_at=clock_timestamp()+interval '10 seconds'`+currentGrant+
		` AND NOT frozen AND issued_at>clock_timestamp()-interval '5 minutes'`, r.GetSubscriber(), r.GetGrantId())
	if err != nil {
		return nil, err
	}
	return v.RenewGrantResponse_builder{GrantId: r.GetGrantId()}.Build(), nil
}

func (c *cell) ReleaseGrant(ctx context.Context, r *v.ReleaseGrantRequest) (*v.ReleaseGrantResponse, error) {
	err := c.updateGrant(ctx, `UPDATE urdr_grants SET grant_id=NULL,end_seq=NULL,issued_at=NULL,expires_at=NULL,catch_up=NULL`+currentGrant, r.GetSubscriber(), cmp.Or(r.GetGrantId(), r.GetRequestId()))
	if err != nil {
		return nil, err
	}
	return &v.ReleaseGrantResponse{}, nil
}

// These end a grant in one statement when there is no failure to record.
const ackGrant = `UPDATE urdr_grants SET checkpoint=end_seq,grant_id=NULL,end_seq=NULL,expires_at=NULL` + currentGrant + ` AND NOT failed AND catch_up IS NULL AND pending_effects='{}'`

func (c *cell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	if r.HasBlocked() || len(r.GetPark()) > 0 {
		return c.settleGrant(ctx, r)
	}
	var err error
	if pos := r.GetThroughPosition(); pos != "" {
		k, e := c.eventKey(pos)
		if e != nil {
			return nil, c.refuse(ctx, e)
		}
		const prefix = `UPDATE urdr_grants SET checkpoint=$4,grant_id=NULL,end_seq=NULL,expires_at=NULL` + currentGrant +
			` AND shard=$3 AND checkpoint<$4 AND $4<=end_seq AND NOT failed AND catch_up IS NULL AND pending_effects='{}' AND EXISTS (SELECT FROM urdr_events WHERE shard=$3 AND seq=$4)`
		err = c.updateGrant(ctx, prefix, r.GetSubscriber(), r.GetGrantId(), k.shard, k.seq)
	} else {
		err = c.updateGrant(ctx, ackGrant, r.GetSubscriber(), r.GetGrantId())
	}
	if connect.CodeOf(err) == connect.CodeAborted {
		return c.settleGrant(ctx, r)
	}
	if err != nil {
		return nil, err
	}
	return &v.AckResponse{}, nil
}

// Passed reads both streams of a token in one statement and so at one time.
func (c *cell) Passed(ctx context.Context, r *v.PassedRequest) (*v.PassedResponse, error) {
	name := r.GetSubscriber()
	if !validName(name) {
		return nil, invalidCellRequest()
	}
	ranges, err := c.tokens.Verify(r.GetToken(), c.db.recordedNow())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	reached := make([]cellstate.Reached, len(ranges))
	if len(ranges) == 0 {
		if err := c.inEpoch(ctx); err != nil {
			return nil, err
		}
		return cellstate.PassedStatus(ranges, reached)
	}
	var shards []int16
	var types, ids, parked, inherited []string
	var versions []int64
	for _, e := range ranges {
		shards = append(shards, c.db.shard(e.Stream))
		types, ids, versions = append(types, e.Stream.Type), append(ids, e.Stream.ID), append(versions, int64(e.Last))
		parked, inherited = append(parked, cellstate.ParkedKey(name, e.Stream)), append(inherited, cellstate.InheritedKey(name, e.Stream))
	}
	rows, err := c.db.pool.Query(ctx, `SELECT EXISTS(SELECT FROM urdr_deleted d WHERE d.shard=r.shard AND d.stream_type=r.type AND d.stream_id=r.id),
 coalesce(e.seq,0),g.name IS NOT NULL AND NOT g.unstarted,coalesce(g.start_seq,0),coalesce(g.checkpoint,0),
 coalesce(p.version,0),p.value,coalesce(i.version,0),i.value
 FROM unnest($2::int2[],$3::text[],$4::text[],$5::int8[],$6::text[],$7::text[]) WITH ORDINALITY r(shard,type,id,version,parked,inherited,n)
 LEFT JOIN urdr_events e ON e.shard=r.shard AND e.stream_type=r.type AND e.stream_id=r.id AND e.version=r.version
 LEFT JOIN urdr_grants g ON g.name=$1 AND g.shard=r.shard
 LEFT JOIN urdr_cell_state p ON p.shard=r.shard AND p.key=r.parked
 LEFT JOIN urdr_cell_state i ON i.shard=r.shard AND i.key=r.inherited
 WHERE `+c.db.inEpoch()+` ORDER BY r.n`, name, shards, types, ids, versions, parked, inherited)
	if err != nil {
		return nil, storageError(err)
	}
	defer rows.Close()
	n := 0
	for ; rows.Next(); n++ {
		e := ranges[n]
		var deleted, started bool
		var seq, start, checkpoint uint64
		var park, inherit v.StateEntry_builder
		if err := rows.Scan(&deleted, &seq, &started, &start, &checkpoint, &park.Version, &park.Value, &inherit.Version, &inherit.Value); err != nil {
			return nil, storageError(err)
		}
		if deleted {
			return nil, cellatomic.Deleted()
		}
		if seq == 0 || e.Position != c.at(shards[n], seq) {
			return nil, connect.NewError(connect.CodeDataLoss, "events of a command are missing")
		}
		// One statement gives the events of a range consecutive sequences.
		first := seq - (e.Last - e.First)
		reached[n] = cellstate.Reached{Started: started, BeforeStart: first <= start, Acknowledged: seq <= checkpoint, Parked: park.Build(), Inherited: inherit.Build()}
	}
	if err := rows.Err(); err != nil {
		return nil, storageError(err)
	}
	if n != len(ranges) {
		return nil, connect.NewError(connect.CodeDataLoss, "events of a command are missing")
	}
	return cellstate.PassedStatus(ranges, reached)
}

func (c *cell) PassedEvent(ctx context.Context, r *v.PassedEventRequest) (*v.PassedEventResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	key, err := c.eventKey(r.GetPosition())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	var head, ack uint64
	var parked bool
	err = c.db.pool.QueryRow(ctx, `SELECT s.seq,coalesce(g.checkpoint,0),coalesce(g.parked>0,false) FROM urdr_shards s
 LEFT JOIN urdr_grants g ON g.shard=s.shard AND g.name=$1 WHERE s.shard=$2 AND `+c.db.inEpoch(), r.GetSubscriber(), key.shard).Scan(&head, &ack, &parked)
	if err != nil {
		return nil, storageError(err)
	}
	if key.seq > head {
		return nil, invalidCellRequest()
	}
	passed := ack >= key.seq
	if passed && parked {
		var held bool
		err := c.db.readTx(ctx, func(tx pgx.Tx) (err error) {
			held, err = holds(ctx, tx, r.GetSubscriber(), key)
			return err
		})
		if err != nil {
			return nil, storageError(err)
		}
		passed = !held
	}
	return v.PassedEventResponse_builder{Passed: passed}.Build(), nil
}

// SubscriberProgress needs one statement unless a stream is parked. The events
// of parked streams take more, and those read the lanes again in one snapshot:
// events that a lane passed in between would count twice or not at all.
func (c *cell) SubscriberProgress(ctx context.Context, names []string) ([]urdr.Progress, error) {
	lanes, err := c.laneStandings(ctx, c.db.pool, names)
	if err != nil {
		return nil, storageError(err)
	}
	standings := make([]cellstate.Standing, len(names))
	if slices.ContainsFunc(lanes, func(l laneStanding) bool { return l.Parked > 0 }) {
		err := c.db.readTx(ctx, func(tx pgx.Tx) (err error) {
			if lanes, err = c.laneStandings(ctx, tx, names); err != nil {
				return err
			}
			clear(standings)
			for i := range lanes {
				if l := &lanes[i]; l.Parked > 0 {
					if err := c.addHeld(ctx, tx, names[l.subscriber], l, &standings[l.subscriber]); err != nil {
						return err
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, storageError(err)
		}
	}
	out := make([]urdr.Progress, len(names))
	for _, l := range lanes {
		p, s := &out[l.subscriber], &standings[l.subscriber]
		s.Lane(l.Lane)
		s.Frozen = s.Frozen || l.frozen
		if err := s.Failure(l.failure); err != nil {
			return nil, err
		}
		if l.oldest != nil {
			s.Event(c.at(l.shard, *l.first), *l.oldest)
		}
		p.TotalEvents += l.head
		p.Behind += l.behind
		p.Parked += l.Parked
		p.Paused = p.Paused || l.paused
		p.HandlerVersion = max(p.HandlerVersion, l.version)
	}
	for i := range out {
		p := &out[i]
		p.Name, p.Source = names[i], c.source
		p.Outstanding, p.Lag = urdr.Outstanding(standings[i]), standings[i].Lag()
	}
	return out, nil
}

// laneStanding is one shard of a subscriber.
type laneStanding struct {
	cellstate.Lane
	subscriber               int
	shard                    int16
	head, checkpoint, behind uint64
	paused, frozen           bool
	version                  uint64
	// oldest and first are the time and the sequence number of the first event
	// after the checkpoint. Deletion can have left none.
	oldest  *time.Time
	first   *uint64
	failure *v.StateEntry
}

// laneStandings counts the events that the lanes have not passed. addHeld adds
// those of parked streams.
func (c *cell) laneStandings(ctx context.Context, db stateReader, names []string) ([]laneStanding, error) {
	markers, failing := make([]string, len(names)), make([]string, len(names))
	for i, name := range names {
		markers[i], failing[i] = cellstate.GenerationKey(name), cellstate.Failing(name)
	}
	rows, err := db.Query(ctx, `SELECT n.i,s.shard,s.seq,coalesce(g.checkpoint,0),coalesce(g.paused,`+pausedField+`,$4),coalesce(g.frozen,false),coalesce(g.handler_version,0),
 coalesce(g.parked,0),coalesce(g.needs,'{}'),coalesce(g.park_limit,0),g.full_since,coalesce(g.operator_skips,0),coalesce(g.pending_effects,'{}'),e.recorded_at,e.seq,coalesce(f.failure_version,0),f.failure
 FROM unnest($1::text[],$2::text[],$3::text[]) WITH ORDINALITY n(name,marker,failing,i) CROSS JOIN urdr_shards s
 LEFT JOIN urdr_grants g ON g.name=n.name AND g.shard=s.shard
 LEFT JOIN LATERAL (SELECT seq,recorded_at FROM urdr_events WHERE shard=s.shard AND seq>coalesce(g.checkpoint,0) ORDER BY seq LIMIT 1) e ON true
 LEFT JOIN urdr_cell_state m ON m.shard=0 AND m.key=n.marker
 LEFT JOIN (SELECT shard,key,version AS failure_version,value AS failure FROM urdr_cell_state) f ON g.failed AND f.shard=s.shard AND f.key=n.failing
 WHERE `+c.db.inEpoch()+` ORDER BY n.i,s.shard`, names, markers, failing, c.Restored())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []laneStanding
	for rows.Next() {
		var l laneStanding
		var full *time.Time
		var failure v.StateEntry_builder
		if err := rows.Scan(&l.subscriber, &l.shard, &l.head, &l.checkpoint, &l.paused, &l.frozen, &l.version,
			&l.Parked, &l.Needs, &l.ParkLimit, &full, &l.OperatorSkips, &l.Effects, &l.oldest, &l.first, &failure.Version, &failure.Value); err != nil {
			return nil, err
		}
		if full != nil {
			l.FullSince = *full
		}
		l.subscriber--
		l.behind = l.head - l.checkpoint
		l.failure = failure.Build()
		out = append(out, l)
	}
	return out, rows.Err()
}

func (c *cell) CaptureReplay(ctx context.Context, r *v.CaptureReplayRequest) (*v.CaptureReplayResponse, error) {
	if typ := r.GetStreamType(); typ != "" && !validName(typ) {
		return nil, invalidCellRequest()
	}
	if err := c.checkResume(ctx, r.GetResumePositions()); err != nil {
		return nil, err
	}
	heads, err := c.db.ShardHeads(ctx)
	if err != nil {
		return nil, storageError(err)
	}
	var cuts []*v.ReplayCut
	for j, seq := range heads {
		if seq == 0 {
			continue
		}
		end := c.at(int16(j), seq)
		cuts = append(cuts, v.ReplayCut_builder{Source: c.source, Shard: int32(j), EndPosition: end}.Build())
	}
	return v.CaptureReplayResponse_builder{Cuts: cuts}.Build(), nil
}

// page scans at most 256 sequence numbers, including other stream types
// and holes left by deleted streams.
func (c *cell) page(ctx context.Context, j int16, after, end uint64, typ string) ([]*v.ClusterRecord, error) {
	raw, err := c.db.ReadShardAfter(ctx, j, after, int(end-after))
	if err != nil {
		return nil, storageError(err)
	}
	var records []*v.ClusterRecord
	for _, rec := range raw {
		if rec.Seq > end {
			break
		}
		if typ == "" || rec.Stream.Type == typ {
			records = append(records, c.clusterRecord(rec))
		}
	}
	return records, nil
}

func (c *cell) ReadReplay(ctx context.Context, r *v.ReadReplayRequest) (*v.ReadReplayResponse, error) {
	typ := r.GetStreamType()
	if r.GetSource() != c.source || typ != "" && !validName(typ) {
		return nil, invalidCellRequest()
	}
	end, err := c.eventKey(r.GetEndPosition())
	if err != nil {
		return nil, c.refuse(ctx, err)
	}
	if int32(end.shard) != r.GetShard() {
		return nil, invalidCellRequest()
	}
	var after uint64
	if r.GetAfterPosition() != "" {
		key, err := c.eventKey(r.GetAfterPosition())
		if err != nil {
			return nil, c.refuse(ctx, err)
		}
		if key.shard != end.shard {
			return nil, invalidCellRequest()
		}
		after = key.seq
	}
	if after >= end.seq {
		if err := c.inEpoch(ctx); err != nil {
			return nil, err
		}
		return v.ReadReplayResponse_builder{NextPosition: r.GetEndPosition(), Done: true}.Build(), nil
	}
	limit := uint64(r.GetLimit())
	if limit == 0 || limit > 256 {
		limit = 256
	}
	stop := min(end.seq, after+limit)
	records, err := c.page(ctx, end.shard, after, stop, typ)
	if err != nil {
		return nil, err
	}
	if page := cellatomic.Page(records); len(page) < len(records) {
		return v.ReadReplayResponse_builder{Records: page, NextPosition: page[len(page)-1].GetPosition()}.Build(), nil
	}
	next := c.at(end.shard, stop)
	return v.ReadReplayResponse_builder{Records: records, NextPosition: next, Done: stop == end.seq}.Build(), nil
}

// readOwners returns what the lanes of a subscriber say about its contract, and
// how many of them started.
func readOwners(ctx context.Context, tx pgx.Tx, name string) (owners []cellstate.Owner, started int, err error) {
	rows, err := tx.Query(ctx, `SELECT contract_id,NOT unstarted,frozen,count(*) FROM urdr_grants WHERE name=$1 GROUP BY 1,2,3`, name)
	if err != nil {
		return nil, 0, err
	}
	owners, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (o cellstate.Owner, err error) {
		var lanes int
		err = row.Scan(&o.ContractID, &o.Started, &o.Frozen, &lanes)
		if o.Started {
			started += lanes
		}
		return o, err
	})
	return owners, started, err
}

// checkLanes reports a subscriber that has lost a lane.
func (c *cell) checkLanes(ctx context.Context, tx pgx.Tx, name string) error {
	stored, err := readState(ctx, tx, 0, []string{cellstate.ContractKey(name)})
	if err != nil {
		return err
	}
	owners, placed, err := readOwners(ctx, tx, name)
	if err != nil {
		return err
	}
	return cellstate.CheckLanes(name, stored[cellstate.ContractKey(name)], owners, placed, c.db.shards)
}

func (c *cell) StartSubscriber(ctx context.Context, r *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error) {
	name, version := r.GetSubscriber(), r.GetHandlerVersion()
	if !validName(name) {
		return nil, invalidCellRequest()
	}
	if err := cellstate.ValidateVersion(version); err != nil {
		return nil, err
	}
	contract, err := cellstate.Registration(r)
	if err != nil {
		return nil, err
	}
	from := r.GetFromSubscriber()
	if r.HasFromSubscriber() && (!validName(from) || from == name) {
		return nil, invalidCellRequest()
	}
	// A pause can create lanes before the first start. Only that start
	// may pick a checkpoint, even when two workers start concurrently.
	const start = `WITH lanes AS (
 SELECT shard FROM urdr_grants WHERE name=$1 AND unstarted ORDER BY shard FOR UPDATE
), started AS (
 UPDATE urdr_grants g SET unstarted=false,contract_id=$4,checkpoint=f.seq,start_seq=f.seq FROM lanes l
 JOIN urdr_shards s USING(shard) LEFT JOIN urdr_grants o ON o.name=$3 AND o.shard=l.shard
 CROSS JOIN LATERAL (SELECT CASE WHEN $2 THEN s.seq ELSE coalesce(o.checkpoint,0) END AS seq) f
 WHERE g.name=$1 AND g.shard=l.shard
)
SELECT max(handler_version) FROM urdr_grants WHERE name=$1`
	var current uint64
	err = c.db.runTx(ctx, func(tx pgx.Tx) error {
		// A concurrent registration conflicts with these reads.
		stored, err := readState(ctx, tx, 0, []string{cellstate.ContractKey(name), cellstate.ContractKey(from)})
		if err != nil {
			return err
		}
		owners, started, err := readOwners(ctx, tx, name)
		if err != nil {
			return err
		}
		registration, err := contract.Register(stored[cellstate.ContractKey(name)], owners)
		if err != nil {
			return err
		}
		if err := cellstate.CheckLanes(name, stored[cellstate.ContractKey(name)], owners, started, c.db.shards); err != nil {
			return err
		}
		var shards []int16
		// The first start takes the position of the source with what waits before it.
		if from != "" && started == 0 {
			sources, placed, err := readOwners(ctx, tx, from)
			if err != nil {
				return err
			}
			if err := cellstate.CheckSource(r, stored[cellstate.ContractKey(from)], sources); err != nil {
				return err
			}
			if err := cellstate.CheckLanes(from, stored[cellstate.ContractKey(from)], sources, placed, c.db.shards); err != nil {
				return err
			}
			// Check the source and copy its position from one snapshot.
			var missing bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT FROM urdr_shards s
 LEFT JOIN urdr_grants g ON g.name=$1 AND g.shard=s.shard
 LEFT JOIN urdr_grants f ON f.name=$2 AND f.shard=s.shard
 WHERE s.seq>0 AND coalesce(g.unstarted,true) AND coalesce(f.unstarted,true))`, name, from).Scan(&missing); err != nil {
				return err
			}
			if missing {
				return cellstate.SourceNotStarted(from)
			}
			shards, err = unstartedFailed(ctx, tx, name, from)
			if err != nil {
				return err
			}
		}
		if err := c.db.createLanes(ctx, tx, name); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, start, name, r.GetFromNow(), from, contract.ID).Scan(&current); err != nil {
			return err
		}
		// The lanes come first, as in every transaction (lockOutWriters).
		if len(registration) > 0 {
			if err := c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Changes: registration}.Build()); err != nil {
				return err
			}
		}
		for _, id := range contract.Processors {
			if _, err := tx.Exec(ctx, `INSERT INTO urdr_processors(processing_id,subscriber) VALUES ($1,$2) ON CONFLICT DO NOTHING`, id, name); err != nil {
				return err
			}
			var owner string
			if err := tx.QueryRow(ctx, `SELECT subscriber FROM urdr_processors WHERE processing_id=$1`, id).Scan(&owner); err != nil {
				return err
			}
			if owner != name {
				return cellstate.AlreadyOwned(id, name, owner)
			}
			if _, err := tx.Exec(ctx, notFormerSQL, id, name); err != nil {
				return err
			}
		}
		if err := emission.Accept(&emissionTx{emissionStore: c.emission, ctx: ctx, tx: tx}, r, started == 0); err != nil {
			return err
		}
		if len(shards) == 0 {
			return nil
		}
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
			return err
		}
		for _, j := range shards {
			streams, err := parkedStreams(ctx, tx, j, from, math.MaxInt32)
			if err != nil {
				return err
			}
			parks, err := readParks(ctx, tx, j, from, streams)
			if err != nil {
				return err
			}
			entries, err := readState(ctx, tx, int32(j), []string{cellstate.Failing(from)})
			if err != nil {
				return err
			}
			changes, err := parks.Copy(name, entries[cellstate.Failing(from)], now.UTC())
			if err != nil {
				return err
			}
			if err := c.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build()); err != nil {
				return err
			}
		}
		return nil
	})
	if code := connect.CodeOf(err); code == connect.CodeFailedPrecondition || code == connect.CodeDataLoss || emission.IsClosed(err) {
		return nil, err
	}
	if err != nil {
		return nil, storageError(err)
	}
	if version > current {
		current, err = c.moveVersion(ctx, name, func(current uint64) (uint64, error) { return max(current, version), nil })
		if err != nil {
			return nil, err
		}
	}
	return v.StartSubscriberResponse_builder{HandlerVersion: current, ContractId: contract.ID}.Build(), nil
}

func (c *cell) SetHandlerVersion(ctx context.Context, r *v.SetHandlerVersionRequest) (*v.SetHandlerVersionResponse, error) {
	name, version := r.GetSubscriber(), r.GetHandlerVersion()
	if !validName(name) {
		return nil, invalidCellRequest()
	}
	if err := cellstate.ValidateVersion(version); err != nil {
		return nil, err
	}
	_, err := c.moveVersion(ctx, name, func(current uint64) (uint64, error) {
		if current == version {
			return 0, cellstate.VersionUnchanged()
		}
		return version, nil
	}, cellstate.VersionAudit(name, r.GetActor(), version)...)
	if err != nil {
		return nil, err
	}
	return &v.SetHandlerVersionResponse{}, nil
}

// moveVersion revokes outstanding grants by changing their IDs. The leases
// stay, so the old handlers have time to stop before the next delivery.
func (c *cell) moveVersion(ctx context.Context, name string, next func(current uint64) (uint64, error), audit ...*v.StateChange) (uint64, error) {
	var version uint64
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		key := cellstate.ContractKey(name)
		stored, err := readState(ctx, tx, 0, []string{key})
		if err != nil {
			return err
		}
		owners, _, err := readOwners(ctx, tx, name)
		if err != nil {
			return err
		}
		if err := cellstate.CheckUnfixed(name, stored[key], owners); err != nil {
			return err
		}
		if !cellstate.Started(owners) {
			return cellstate.VersionUnchanged()
		}
		var current uint64
		var paused bool
		err = tx.QueryRow(ctx, `SELECT handler_version,paused FROM urdr_grants WHERE name=$1 ORDER BY shard LIMIT 1 FOR UPDATE`, name).Scan(&current, &paused)
		if err != nil {
			return err
		}
		if version, err = next(current); err != nil || version == current {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE urdr_grants SET `+restartLane+`,
 grant_id=CASE WHEN grant_id IS NOT NULL THEN gen_random_uuid()::text END WHERE name=$1`, name); err != nil {
			return err
		}
		return c.db.mark(ctx, tx, cellstate.Mark(name, cellstate.Marker{Paused: paused, HandlerVersion: version}, audit...), restore.Subscriber{Name: name, HandlerVersion: version})
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return 0, err
		}
		return 0, storageError(err)
	}
	return version, nil
}

func (c *cell) PauseSubscriber(ctx context.Context, r *v.PauseSubscriberRequest) (*v.PauseSubscriberResponse, error) {
	if !validName(r.GetSubscriber()) {
		return nil, invalidCellRequest()
	}
	err := c.db.runTx(ctx, func(tx pgx.Tx) error {
		name := r.GetSubscriber()
		update := func() (pgconn.CommandTag, error) {
			return tx.Exec(ctx, `UPDATE urdr_grants SET paused=$2,`+restartLane+` WHERE name=$1
 AND EXISTS(SELECT FROM urdr_grants WHERE name=$1 AND paused<>$2)`, name, r.GetPaused())
		}
		result, err := update()
		if err == nil && result.RowsAffected() == 0 {
			// Without a lane only the marker tells the state. A refusal rolls the
			// new lanes back.
			if err = c.checkLanes(ctx, tx, name); err == nil {
				err = c.db.createLanes(ctx, tx, name)
			}
			if err == nil {
				result, err = update()
			}
		}
		if err != nil {
			return err
		}
		if result.RowsAffected() == 0 {
			return connect.NewError(connect.CodeFailedPrecondition, "subscriber already in requested state")
		}
		var version uint64
		if err := tx.QueryRow(ctx, `SELECT max(handler_version) FROM urdr_grants WHERE name=$1`, name).Scan(&version); err != nil {
			return err
		}
		marker := cellstate.Marker{Paused: r.GetPaused(), HandlerVersion: version}
		return c.db.mark(ctx, tx, cellstate.Mark(name, marker, cellstate.PauseAudit(name, r.GetActor(), r.GetPaused())...), restore.Subscriber{Name: name, HandlerVersion: version})
	})
	if err != nil {
		if connect.CodeOf(err) != connect.CodeUnknown {
			return nil, err
		}
		return nil, storageError(err)
	}
	return &v.PauseSubscriberResponse{}, nil
}

// mark applies r, which writes the markers of the subscribers, and gives their
// lanes the same generation and handler version. A failure counts only in the
// generation of the marker, and a delivery takes the one of its lane.
//
// A marker that is lost would count from one again. When the lanes have reached a
// later generation, it goes on after the present time, which no count of pauses
// reaches, and after the lanes in case the clock went back.
func (s *database) mark(ctx context.Context, tx pgx.Tx, r *v.ApplyStateRequest, subs ...restore.Subscriber) error {
	var names, keys []string
	var versions []int64
	for _, sub := range subs {
		names, keys, versions = append(names, sub.Name), append(keys, cellstate.GenerationKey(sub.Name)), append(versions, int64(sub.HandlerVersion))
	}
	if _, err := tx.Exec(ctx, `INSERT INTO urdr_cell_state(shard,key,version,value)
 SELECT 0,k.key,greatest(l.reached,(extract(epoch FROM clock_timestamp())*1000000)::int8),''
 FROM unnest($1::text[],$2::text[]) k(name,key) CROSS JOIN LATERAL (SELECT max(epoch) AS reached FROM urdr_grants WHERE name=k.name) l
 WHERE l.reached>coalesce((SELECT version FROM urdr_cell_state WHERE shard=0 AND key=k.key),0)
 ON CONFLICT(shard,key) DO UPDATE SET version=excluded.version`, names, keys); err != nil {
		return err
	}
	if err := s.applyState(ctx, tx, r); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE urdr_grants g SET epoch=m.version,handler_version=k.handler
 FROM unnest($1::text[],$2::text[],$3::int8[]) k(name,key,handler) JOIN urdr_cell_state m ON m.shard=0 AND m.key=k.key
 WHERE g.name=k.name`, names, keys, versions)
	return err
}
