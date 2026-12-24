package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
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
const checkEmission = `SELECT CASE WHEN (NOT $4::bool OR current_setting('urdr.claim', true) IS NOT DISTINCT FROM 'true')
 AND count(*) FILTER (WHERE version=$2 AND epoch=$3) <> cardinality($1::int2[])
 THEN ('` + emissionChanged + ` ' || count(*))::int END
 FROM (SELECT version,epoch FROM urdr_emission WHERE shard=ANY($1::int2[]) ORDER BY shard FOR SHARE) e`

func readEmissionCheck(br pgx.BatchResults) error {
	_, err := br.Exec()
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && strings.Contains(pgErr.Message, emissionChanged) {
		return errEmissionChanged
	}
	return err
}

func shardsOf(shards []int16) []int16 { return slices.Compact(slices.Sorted(slices.Values(shards))) }

func (e *emissionStore) Identity() (source, epoch string) { return e.c.source, e.c.tokens.Epoch() }

func (e *emissionStore) get(ctx context.Context, tx pgx.Tx, lock string) emission.Get {
	return func(key string) ([]byte, error) {
		var value []byte
		err := tx.QueryRow(ctx, "SELECT value FROM urdr_emission_records WHERE key=$1"+lock, key).Scan(&value)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return value, err
	}
}

// Read checks the epoch in the snapshot of the records.
func (e *emissionStore) Read(ctx context.Context, fn func(emission.Get) error) error {
	return e.inTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if err := e.checkEpoch(ctx, tx); err != nil {
			return err
		}
		return fn(e.get(ctx, tx, ""))
	})
}

// Update relies on row locks and not on the isolation level: what it reads
// after waiting for the writers has to include what they wrote.
func (e *emissionStore) Update(ctx context.Context, fn func(emission.Tx) error) error {
	return e.update(ctx, func(tx pgx.Tx) error { return fn(&emissionTx{emissionStore: e, ctx: ctx, tx: tx}) })
}

// update checks the epoch twice. The first check keeps fn from answering out of
// another epoch. If the last one passes, all that fn has read is from before a
// process adopted a new epoch, and so is this transaction.
func (e *emissionStore) update(ctx context.Context, fn func(pgx.Tx) error) error {
	return e.inTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if err := e.checkEpoch(ctx, tx); err != nil {
			return err
		}
		if err := fn(tx); err != nil {
			return err
		}
		return e.checkEpoch(ctx, tx)
	})
}

func (e *emissionStore) inTx(ctx context.Context, opts pgx.TxOptions, fn func(pgx.Tx) error) error {
	return emissionError(retryTx(ctx, func() error { return pgx.BeginTxFunc(ctx, e.c.db.pool, opts, fn) }))
}

// checkEpoch refuses a process that opened the database before a restore.
func (e *emissionStore) checkEpoch(ctx context.Context, tx pgx.Tx) error {
	var former bool
	err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM urdr_emission WHERE epoch<>$1)", e.c.tokens.Epoch()).Scan(&former)
	if err == nil && former {
		return connect.NewError(connect.CodeUnavailable, "the database has another epoch than when it was opened")
	}
	return err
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
}

func (t *emissionTx) Get(key string) ([]byte, error) {
	return t.get(t.ctx, t.tx, " FOR UPDATE")(key)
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
		return connect.NewError(connect.CodeDataLoss, "a shard has no emission control record")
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
		return store.ScopePosition(t.c.source, store.EventKey{Shard: shard, Seq: uint64(seq)}.String()), nil
	})
}

func (t *emissionTx) Group(name string) (*v.GroupContract, error) {
	// A registration can commit between the two reads. It stores the lanes and
	// the contract at once, so read the lanes first: whoever finds them finds
	// the contract too.
	rows, err := t.tx.Query(t.ctx, "SELECT contract_id,NOT unstarted,count(*) FROM urdr_grants WHERE name=$1 GROUP BY 1,2", name)
	if err != nil {
		return nil, err
	}
	started := 0
	owners, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (o cellstate.Owner, err error) {
		var lanes int
		err = row.Scan(&o.ContractID, &o.Started, &lanes)
		if o.Started {
			started += lanes
		}
		return o, err
	})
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
		seqs[j] = int64(last.Seq)
	}
	err = t.tx.QueryRow(t.ctx, `SELECT NOT EXISTS(SELECT FROM unnest($2::int8[]) WITH ORDINALITY AS cut(seq,n)
 LEFT JOIN urdr_grants g ON g.name=$1 AND g.shard=cut.n-1
 WHERE cut.seq>0 AND (g.name IS NULL OR g.unstarted OR g.checkpoint<cut.seq OR g.parked>0))`, name, seqs).Scan(&done)
	return done, err
}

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
 WHERE shard=ANY($1) AND version=$2 AND epoch=$3`, shardsOf(shards), int64(d.Version()), e.c.tokens.Epoch()).Scan(&active)
	if err != nil {
		return storageError(err)
	}
	if !active {
		return errEmissionChanged
	}
	return nil
}
