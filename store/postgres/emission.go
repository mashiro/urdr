package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/restore"
	"github.com/mashiro/urdr/store"
)

type emissionService = emission.Service

// emissionStore keeps the records of the emission contract. Every shard has a
// control row, which a write locks for share and a change for update. A write
// that waited for a change therefore starts over and sees the new version.
type emissionStore struct {
	c     *cell
	known emission.Definitions
}

const emissionChanged = `urdr: the emission contract has changed`

// errEmissionChanged asks for another attempt with the active definition.
var errEmissionChanged = errors.New(emissionChanged)

// checkEmission fails the batch of a command that is not a replay when a shard
// that it touches has another version than the command was checked against.
const checkEmission = `SELECT CASE WHEN (NOT $3::bool OR current_setting('urdr.claim', true) IS NOT DISTINCT FROM 'true')
 AND count(*) FILTER (WHERE version=$2) <> cardinality($1::int2[])
 THEN ('` + emissionChanged + ` ' || count(*))::int END
 FROM (SELECT version FROM urdr_emission WHERE shard=ANY($1::int2[]) ORDER BY shard FOR SHARE) e`

func readEmissionCheck(br pgx.BatchResults) error {
	_, err := br.Exec()
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && strings.Contains(pgErr.Message, emissionChanged) {
		return errEmissionChanged
	}
	return err
}

// errNoControl reports a shard that no write can check the contract on.
var errNoControl = connect.NewError(connect.CodeDataLoss, "a shard has no emission control record")

func shardsOf(shards []int16) []int16 { return slices.Compact(slices.Sorted(slices.Values(shards))) }

func (e *emissionStore) Identity() (source, epoch string) { return e.c.source, e.c.Epoch() }

func emissionGet(ctx context.Context, tx pgx.Tx, lock string) emission.Get {
	return func(key string) ([]byte, error) {
		var value []byte
		err := tx.QueryRow(ctx, "SELECT value FROM urdr_emission_records WHERE key=$1"+lock, key).Scan(&value)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return value, err
	}
}

func (e *emissionStore) Read(ctx context.Context, fn func(emission.Get) error) error {
	return emissionError(e.c.db.readTx(ctx, func(tx pgx.Tx) error { return fn(emissionGet(ctx, tx, "")) }))
}

func (e *emissionStore) Update(ctx context.Context, fn func(emission.Tx) error) error {
	return e.update(ctx, func(tx pgx.Tx) error { return fn(&emissionTx{emissionStore: e, ctx: ctx, tx: tx}) })
}

// lockChange keeps deletions and a restore out until the transaction ends. Both
// lock urdr_grants first, so the change waits for them before it holds anything
// that they need. Workers go on.
const lockChange = "LOCK TABLE urdr_grants IN ROW SHARE MODE"

// update relies on locks and not on the isolation level: what it reads after
// waiting for the writers has to include what they wrote. The epoch cannot
// change after the first check.
func (e *emissionStore) update(ctx context.Context, fn func(pgx.Tx) error) error {
	begin := "BEGIN ISOLATION LEVEL READ COMMITTED; " + lockChange + "; SELECT " + e.c.db.fenceSQL()
	return emissionError(retryTx(ctx, func() error {
		return fenced(pgx.BeginTxFunc(ctx, e.c.db.pool, pgx.TxOptions{BeginQuery: begin}, fn))
	}))
}

// Exclude keeps every writer of a stream or a lane out. It holds the tables only
// for the few statements of fn.
func (e *emissionStore) Exclude(ctx context.Context, fn func(emission.Tx) error) error {
	return emissionError(retryTx(ctx, func() error {
		return e.c.db.tryLockedTx(ctx, lockOutWriters, func(tx pgx.Tx) error {
			return fn(&emissionTx{emissionStore: e, ctx: ctx, tx: tx})
		})
	}))
}

func (e *emissionStore) Sweep(ctx context.Context, ref store.StreamRef) error {
	err := e.c.db.deleteStream(ctx, ref, e.c, func(pgx.Tx) error { return nil })
	if err == nil {
		e.c.nextSweep.Store(0)
	}
	return emissionError(err)
}

// emissionError keeps the answers of the service.
func emissionError(err error) error {
	if err == nil || connect.CodeOf(err) != connect.CodeUnknown {
		return err
	}
	return storageError(err)
}

func (e *emissionStore) DropClaims(ctx context.Context, namespace string) (more bool, err error) {
	const page = 1024
	err = e.update(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM urdr_unique WHERE ctid IN (
 SELECT ctid FROM urdr_unique WHERE namespace=$1 LIMIT $2 FOR UPDATE)`, namespace, page)
		more = tag.RowsAffected() == page
		return err
	})
	return more && err == nil, err
}

type emissionTx struct {
	*emissionStore
	ctx context.Context
	tx  pgx.Tx
	// reads says that a serializable transaction only reads the records. A lock
	// on them would come after those on the tables of a deletion, against the
	// order of the changes.
	reads bool
}

func (t *emissionTx) Get(key string) ([]byte, error) {
	if t.reads {
		return emissionGet(t.ctx, t.tx, "")(key)
	}
	get := emissionGet(t.ctx, t.tx, " FOR UPDATE")
	if value, err := get(key); value != nil || err != nil {
		return value, err
	}
	// A record that does not exist cannot be locked. Two changes would both be
	// the first one.
	if _, err := t.tx.Exec(t.ctx, "LOCK TABLE urdr_emission_records IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return nil, err
	}
	return get(key)
}

func (t *emissionTx) Put(key string, value []byte) error {
	_, err := t.tx.Exec(t.ctx, `INSERT INTO urdr_emission_records(key,value) VALUES($1,$2)
 ON CONFLICT(key) DO UPDATE SET value=excluded.value`, key, sqlBytes(value))
	return err
}

// Stop locks the control rows in the order in which commands lock them.
func (t *emissionTx) Stop() error {
	var locked int
	err := t.tx.QueryRow(t.ctx, `SELECT count(*) FROM (SELECT FROM urdr_emission ORDER BY shard FOR UPDATE) e`).Scan(&locked)
	if err == nil && locked != t.c.Shards() {
		return errNoControl
	}
	return err
}

func (t *emissionTx) SetVersion(version uint64) error {
	if err := t.Stop(); err != nil {
		return err
	}
	tag, err := t.tx.Exec(t.ctx, `UPDATE urdr_emission SET version=$1 WHERE version=$1::int8-1`, int64(version))
	if err == nil && tag.RowsAffected() != int64(t.c.Shards()) {
		return connect.NewError(connect.CodeDataLoss, "a shard has another version of the emission contract")
	}
	return err
}

func (t *emissionTx) Written(typ string) (has bool, err error) {
	err = t.tx.QueryRow(t.ctx, `SELECT EXISTS(SELECT FROM urdr_streams WHERE stream_type=$1 AND version>0)`, typ).Scan(&has)
	return has, err
}

func (t *emissionTx) Ends() ([]string, error) {
	rows, err := t.tx.Query(t.ctx, "SELECT shard,seq FROM urdr_shards ORDER BY shard")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		var shard int16
		var seq int64
		if err := row.Scan(&shard, &seq); err != nil || seq == 0 {
			return "", err
		}
		return t.c.at(shard, uint64(seq)), nil
	})
}

func (t *emissionTx) Group(name string) (*v.GroupContract, error) {
	// A registration can commit between the two reads. It stores the lanes and
	// the contract at once, so read the lanes first: whoever finds them finds
	// the contract too.
	owners, started, err := readOwners(t.ctx, t.tx, name)
	if err != nil {
		return nil, err
	}
	key := cellstate.ContractKey(name)
	entries, err := readState(t.ctx, t.tx, 0, []string{key})
	if err != nil {
		return nil, err
	}
	return cellstate.Group(name, entries[key], owners, started == t.c.Shards())
}

func (t *emissionTx) Handled(name string, ends []string) (done bool, err error) {
	seqs := make([]int64, len(ends))
	for j, end := range ends {
		if end == "" {
			continue
		}
		last, err := t.c.eventKey(end)
		if err != nil {
			return false, err
		}
		seqs[j] = int64(last.seq)
	}
	err = t.tx.QueryRow(t.ctx, `SELECT NOT EXISTS(SELECT FROM unnest($2::int8[]) WITH ORDINALITY AS cut(seq,n)
 LEFT JOIN urdr_grants g ON g.name=$1 AND g.shard=cut.n-1
 WHERE cut.seq>0 AND (g.name IS NULL OR g.unstarted OR g.checkpoint<cut.seq OR g.parked>0))`, name, seqs).Scan(&done)
	return done, err
}

func (t *emissionTx) State(shard int, prefix, after string, limit int) ([]*v.StateEntry, error) {
	return scanState(t.ctx, t.tx, "", int32(shard), prefix, after, limit)
}

func (t *emissionTx) Change(shard int, changes ...*v.StateChange) error {
	return t.c.db.applyState(t.ctx, t.tx, v.ApplyStateRequest_builder{Shard: int32(shard), Changes: changes}.Build())
}

func (t *emissionTx) Forget(shard int, e *v.StateEntry) error {
	_, err := t.tx.Exec(t.ctx, "DELETE FROM urdr_cell_state WHERE shard=$1 AND key=$2 AND version=$3 AND value=$4", shard, e.GetKey(), int64(e.GetVersion()), sqlBytes(e.GetValue()))
	return err
}

func (t *emissionTx) Now() (now time.Time, err error) {
	err = t.tx.QueryRow(t.ctx, "SELECT clock_timestamp()").Scan(&now)
	return now, err
}

func (t *emissionTx) Known(name string) (known bool, err error) {
	err = t.tx.QueryRow(t.ctx, `SELECT EXISTS(SELECT FROM urdr_grants WHERE name=$1)
 OR EXISTS(SELECT FROM urdr_cell_state WHERE shard=0 AND key=ANY($2::text[]))`, name, cellstate.SubscriberKeys(name)).Scan(&known)
	return known, err
}

// lockLanes keeps workers from the lanes of a group in the order of every
// other transaction, before anything about them is read.
func (t *emissionTx) lockLanes(name string) error {
	var locked int
	err := t.tx.QueryRow(t.ctx, `SELECT count(*) FROM (SELECT FROM urdr_grants WHERE name=$1 ORDER BY shard FOR UPDATE) g`, name).Scan(&locked)
	if err == nil && locked != t.c.Shards() {
		return connect.Errorf(connect.CodeDataLoss, "subscriber %q has no lane on some shard", name)
	}
	return err
}

func (t *emissionTx) SetLanes(name, contractID string, frozen bool) error {
	if err := t.lockLanes(name); err != nil {
		return err
	}
	if _, err := t.tx.Exec(t.ctx, `UPDATE urdr_grants SET contract_id=$2,frozen=$3,`+restartLane+` WHERE name=$1`, name, contractID, frozen); err != nil {
		return err
	}
	return t.mark(name)
}

// mark starts a generation in which everything is as before.
func (t *emissionTx) mark(name string) error {
	var m cellstate.Marker
	if err := t.tx.QueryRow(t.ctx, `SELECT bool_or(paused),max(handler_version) FROM urdr_grants WHERE name=$1`, name).Scan(&m.Paused, &m.HandlerVersion); err != nil {
		return err
	}
	return t.c.db.mark(t.ctx, t.tx, cellstate.Mark(name, m), restore.Subscriber{Name: name, HandlerVersion: m.HandlerVersion})
}

func (t *emissionTx) Fence(name string) (ended bool, err error) {
	if err := t.lockLanes(name); err != nil {
		return false, err
	}
	if err := t.tx.QueryRow(t.ctx, `SELECT NOT EXISTS(SELECT FROM urdr_grants WHERE name=$1 AND grant_id IS NOT NULL AND expires_at>clock_timestamp())`, name).Scan(&ended); err != nil || !ended {
		return false, err
	}
	_, err = t.tx.Exec(t.ctx, `UPDATE urdr_grants SET grant_id=NULL,end_seq=NULL,expires_at=NULL,catch_up=NULL WHERE name=$1`, name)
	return err == nil, err
}

func (t *emissionTx) Unresolved(name string) (open bool, err error) {
	err = t.tx.QueryRow(t.ctx, `SELECT EXISTS(SELECT FROM urdr_grants WHERE name=$1 AND pending_effects<>'{}')`, name).Scan(&open)
	return open, err
}

func (t *emissionTx) Fork(from, to, contractID string) error {
	tag, err := t.tx.Exec(t.ctx, `INSERT INTO urdr_grants(name,shard,checkpoint,start_seq,contract_id,unstarted,paused,frozen)
 SELECT $2,shard,checkpoint,start_seq,$3,false,paused,true FROM urdr_grants WHERE name=$1 ORDER BY shard ON CONFLICT DO NOTHING`, from, to, contractID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != int64(t.c.Shards()) {
		// A registration came first. Its lanes were not in sight.
		return connect.Errorf(connect.CodeAborted, "subscriber %q has just been registered", to)
	}
	return t.mark(to)
}

func (t *emissionTx) Drop(name string) error {
	if err := t.lockLanes(name); err != nil {
		return err
	}
	shards := make([]int16, t.c.Shards())
	for j := range shards {
		shards[j] = int16(j)
	}
	if _, err := t.tx.Exec(t.ctx, clearLanes, shards, leftBehind(name)); err != nil {
		return err
	}
	if _, err := t.tx.Exec(t.ctx, `DELETE FROM urdr_cell_state WHERE shard=0 AND key=ANY($1::text[])`, cellstate.SubscriberKeys(name)); err != nil {
		return err
	}
	_, err := t.tx.Exec(t.ctx, `DELETE FROM urdr_grants WHERE name=$1`, name)
	return err
}

func (t *emissionTx) Owner(id string) (owner string, err error) {
	err = t.tx.QueryRow(t.ctx, `SELECT coalesce((SELECT subscriber FROM urdr_processors WHERE processing_id=$1),'')`, id).Scan(&owner)
	return owner, err
}

// notFormerSQL is for a subscriber that has the processing ID again.
const notFormerSQL = `DELETE FROM urdr_former_processors WHERE processing_id=$1 AND subscriber=$2`

func (t *emissionTx) SetOwner(id, name string) error {
	if name == "" {
		_, err := t.tx.Exec(t.ctx, `WITH gone AS (DELETE FROM urdr_processors WHERE processing_id=$1 RETURNING processing_id,subscriber)
 INSERT INTO urdr_former_processors(processing_id,subscriber) SELECT processing_id,subscriber FROM gone ON CONFLICT DO NOTHING`, id)
		return err
	}
	if _, err := t.tx.Exec(t.ctx, `INSERT INTO urdr_processors(processing_id,subscriber) VALUES($1,$2)
 ON CONFLICT(processing_id) DO UPDATE SET subscriber=excluded.subscriber`, id, name); err != nil {
		return err
	}
	_, err := t.tx.Exec(t.ctx, notFormerSQL, id, name)
	return err
}

// Hold locks the lanes, so a pull that has not seen the limit starts over.
func (t *emissionTx) Hold(names []string) error { return t.limit(names, "0") }

// Cut reads the ends only after it has locked the lanes. No grant that is out
// then reaches beyond them.
func (t *emissionTx) Cut(names []string) ([]string, error) {
	if err := t.Hold(names); err != nil {
		return nil, err
	}
	ends, err := t.Ends()
	if err != nil {
		return nil, err
	}
	// The events after these ends do not count, even if they are there by now.
	seqs := make([]int64, len(ends))
	for j, end := range ends {
		if end != "" {
			key, err := t.c.eventKey(end)
			if err != nil {
				return nil, err
			}
			seqs[j] = int64(key.seq)
		}
	}
	return ends, t.limit(names, "($2::int8[])[g.shard+1]", seqs)
}

func (t *emissionTx) Open(names []string) error { return t.limit(names, "NULL") }

// limit names a lane by its key. A worker that changes the lane meanwhile gives
// it another ctid, and an update by that would leave it out.
func (t *emissionTx) limit(names []string, value string, args ...any) error {
	_, err := t.tx.Exec(t.ctx, `UPDATE urdr_grants g SET limit_seq=`+value+`
 FROM (SELECT name,shard FROM urdr_grants WHERE name=ANY($1) ORDER BY name,shard FOR UPDATE) l WHERE g.name=l.name AND g.shard=l.shard`, append([]any{names}, args...)...)
	return err
}

func (t *emissionTx) Starts(name string) ([]string, error) {
	starts := make([]string, t.c.Shards())
	rows, err := t.tx.Query(t.ctx, "SELECT shard,start_seq FROM urdr_grants WHERE name=$1 AND start_seq>0", name)
	if err != nil {
		return nil, err
	}
	var shard int16
	var seq uint64
	_, err = pgx.ForEachRow(rows, []any{&shard, &seq}, func() error {
		starts[shard] = t.c.at(shard, seq)
		return nil
	})
	return starts, err
}

func (t *emissionTx) ShardOf(position string) (int, error) {
	key, err := t.c.eventKey(position)
	return int(key.shard), err
}

func (t *emissionTx) ComparePositions(a, b string) (int, bool) { return t.c.ComparePositions(a, b) }

// Claim updates the stream row without a change, so that a deletion of the
// stream runs either before it or again after it, and finds the claims.
func (t *emissionTx) Claim(r *v.CommitAtomicRequest) error {
	ref := cellatomic.Ref(r.GetDecisions()[0])
	tag, err := t.tx.Exec(t.ctx, "UPDATE urdr_streams SET version=version WHERE stream_type=$1 AND stream_id=$2", ref.Type, ref.ID)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	batch := new(pgx.Batch)
	batch.Queue("SELECT set_config('urdr.append','true',true)")
	queueUniques(batch, uniqueOps(r))
	if err := t.tx.SendBatch(t.ctx, batch).Close(); t.c.db.IsUniqueViolation(err) {
		return connect.NewError(connect.CodeAlreadyExists, "value already claimed")
	} else if err != nil {
		return err
	}
	return nil
}

const (
	streamClosed  = "closed"
	streamErasing = "erasing"
)

func (t *emissionTx) ForgetSends(ref store.StreamRef) (positions []string, err error) {
	shard := t.c.db.shard(ref)
	rows, err := t.tx.Query(t.ctx, "SELECT name,pending_effects FROM urdr_grants WHERE shard=$1 AND pending_effects<>'{}' FOR UPDATE", shard)
	if err != nil {
		return nil, err
	}
	type lane struct {
		Name    string
		Effects cellstate.PendingEffects
	}
	lanes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[lane])
	if err != nil {
		return nil, err
	}
	for _, l := range lanes {
		rest, gone := l.Effects.Forget(ref)
		if len(gone) == 0 {
			continue
		}
		if _, err := t.tx.Exec(t.ctx, "UPDATE urdr_grants SET pending_effects=$3 WHERE shard=$1 AND name=$2", shard, l.Name, rest); err != nil {
			return nil, err
		}
		positions = append(positions, gone...)
	}
	return positions, nil
}

func (t *emissionTx) Shards() int { return t.c.Shards() }

func (t *emissionTx) Mark(ref store.StreamRef) (emission.Mark, error) {
	return t.c.db.streamMark(t.ctx, t.tx, ref)
}

func (s *database) streamMark(ctx context.Context, tx pgx.Tx, ref store.StreamRef) (emission.Mark, error) {
	var state string
	err := tx.QueryRow(ctx, "SELECT state FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3", s.shard(ref), ref.Type, ref.ID).Scan(&state)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return emission.Open, nil
	case err != nil:
		return 0, err
	case state == streamClosed:
		return emission.Closed, nil
	}
	return emission.Erased, nil
}

// SetMark also updates the stream row without a change. An append that has its
// snapshot from before this transaction then starts over, and so does one that
// makes the row. One that only reads the stream finds markDeletion.
func (t *emissionTx) SetMark(ref store.StreamRef, m emission.Mark) error {
	shard := t.c.db.shard(ref)
	if m == emission.Open {
		_, err := t.tx.Exec(t.ctx, "DELETE FROM urdr_deleted WHERE shard=$1 AND stream_type=$2 AND stream_id=$3 AND state=$4", shard, ref.Type, ref.ID, streamClosed)
		return err
	}
	if _, err := t.tx.Exec(t.ctx, "UPDATE urdr_streams SET version=version WHERE stream_type=$1 AND stream_id=$2", ref.Type, ref.ID); err != nil {
		return err
	}
	if err := t.c.db.markDeletion(t.ctx, t.tx); err != nil {
		return err
	}
	state := streamClosed
	if m == emission.Erased {
		state = streamErasing
		if _, err := t.tx.Exec(t.ctx, "DELETE FROM urdr_rows WHERE stream_type=$1 AND stream_id=$2", ref.Type, ref.ID); err != nil {
			return err
		}
	}
	_, err := t.tx.Exec(t.ctx, `INSERT INTO urdr_deleted(shard,stream_type,stream_id,state) VALUES($1,$2,$3,$4)
 ON CONFLICT(shard,stream_type,stream_id) DO UPDATE SET state=excluded.state,deleted_at=excluded.deleted_at WHERE urdr_deleted.state<>'deleted'`, shard, ref.Type, ref.ID, state)
	return err
}

func (t *emissionTx) Followers(ref store.StreamRef) ([]string, error) {
	rows, err := t.tx.Query(t.ctx, "SELECT name FROM urdr_grants WHERE shard=$1 AND NOT unstarted", t.c.db.shard(ref))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (t *emissionTx) Drained(r *v.DeleteStreamRequest) error {
	ref := cellatomic.Ref(r)
	shard := t.c.db.shard(ref)
	var last int64
	err := t.tx.QueryRow(t.ctx, "SELECT coalesce(MAX(seq),0) FROM urdr_events WHERE shard=$1 AND stream_type=$2 AND stream_id=$3", shard, ref.Type, ref.ID).Scan(&last)
	if err != nil || last == 0 {
		return err
	}
	return t.c.checkSubscribers(t.ctx, t.tx, r, shard, last)
}

func (t *emissionTx) Unpark(ref store.StreamRef) error {
	names, err := t.Followers(ref)
	if err != nil {
		return err
	}
	shard := t.c.db.shard(ref)
	keys := make([]string, len(names))
	for i, name := range names {
		keys[i] = cellstate.ParkedKey(name, ref)
	}
	held, err := readState(t.ctx, t.tx, int32(shard), keys)
	if err != nil || len(held) == 0 {
		return err
	}
	var gone []*v.StateChange
	for key := range held {
		gone = append(gone, cellstate.Delete(key, cellstate.Any))
	}
	return t.Change(int(shard), gone...)
}

// current runs fn with the newest definition that this process knows, and with
// the active one after fn has found another version in the control rows.
func (e *emissionStore) current(ctx context.Context, fn func(*emission.Definition) error) error {
	d, err := e.known.Known(ctx, e)
	for range 8 {
		if err != nil {
			return err
		}
		if err := fn(d); !errors.Is(err, errEmissionChanged) {
			return err
		}
		d, err = e.known.Load(ctx, e)
	}
	return emission.Changed()
}

// verify tells whether a definition is the one of all these shards.
func (e *emissionStore) verify(ctx context.Context, d *emission.Definition, shards []int16) error {
	var active bool
	err := e.c.db.pool.QueryRow(ctx, `SELECT count(*)=cardinality($1::int2[]) FROM urdr_emission
 WHERE shard=ANY($1) AND version=$2 AND `+e.c.db.inEpoch(), shardsOf(shards), int64(d.Version())).Scan(&active)
	if err != nil {
		return storageError(err)
	}
	if !active {
		return errEmissionChanged
	}
	return nil
}
