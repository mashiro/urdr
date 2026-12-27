package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"

	"connectrpc.com/connect/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/internal/restore"
	"github.com/mashiro/urdr/recovery"
)

type recoveryStorage struct {
	db     *database
	epochs recovery.EpochRegistry
}

// OpenRecovery opens a restored database for recovery, with the URL that Open
// takes. It works while Open refuses the database.
func OpenRecovery(ctx context.Context, raw string, epochs recovery.EpochRegistry) (recovery.Storage, error) {
	return Driver{}.OpenRecovery(ctx, raw, epochs)
}

// OpenRecovery opens a restored database with the settings of the driver. It
// ignores Options, because the database knows its number of shards.
func (d Driver) OpenRecovery(ctx context.Context, raw string, epochs recovery.EpochRegistry) (recovery.Storage, error) {
	cfg, err := d.poolConfig(raw)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s, err := NewRecovery(ctx, pool, epochs)
	if err != nil {
		pool.Close()
	}
	return s, err
}

// NewRecovery opens a restored database on pool for recovery. On success the
// result owns the pool.
func NewRecovery(ctx context.Context, pool *pgxpool.Pool, epochs recovery.EpochRegistry) (recovery.Storage, error) {
	meta, err := readMeta(ctx, pool)
	if err != nil {
		return nil, err
	}
	if meta["schema_version"] != schemaVersion {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "postgres: the database has schema version %q, but this program recovers version %s", meta["schema_version"], schemaVersion)
	}
	shards, err := strconv.Atoi(meta["shard_count"])
	if err != nil {
		return nil, fmt.Errorf("postgres: invalid shard_count: %w", err)
	}
	return recoveryStorage{newStore(pool, newOptions([]Option{WithShards(shards)})), epochs}, nil
}

func (r recoveryStorage) Close() error { r.db.Close(); return nil }

func (r recoveryStorage) identity(ctx context.Context, tx querier) (*binding, map[string]string, error) {
	meta, err := readMeta(ctx, tx)
	if err != nil {
		return nil, nil, err
	}
	b, err := newBinding(meta, r.db.shards)
	return b, meta, err
}

const setMeta = `INSERT INTO urdr_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=excluded.value`

// lockSQL makes the writers of a stale process wait. As the first statement it
// runs before the transaction's snapshot, which then has their last commits.
// The order is that of the other writers, as for lockOutWriters.
const lockSQL = "LOCK TABLE urdr_grants, urdr_cell_state, urdr_waits, urdr_streams, urdr_shards, urdr_meta IN EXCLUSIVE MODE"

func (r recoveryStorage) tx(ctx context.Context, fn func(pgx.Tx) error) error {
	return retryTx(ctx, func() error {
		return pgx.BeginTxFunc(ctx, r.db.pool, pgx.TxOptions{BeginQuery: beginSQL + "; " + lockSQL}, fn)
	})
}

// approvalKey names the approval that opened the database in an epoch.
func approvalKey(epoch string) string { return "restore/" + epoch }

func (r recoveryStorage) Isolate(ctx context.Context, epoch string) error {
	fresh, err := restore.Reserve(ctx, r.epochs, epoch)
	if err != nil {
		return err
	}
	return r.tx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT shard,seq FROM urdr_shards`)
		if err != nil {
			return err
		}
		ends := make([]string, r.db.shards)
		var shard int16
		var seq uint64
		if _, err := pgx.ForEachRow(rows, []any{&shard, &seq}, func() error {
			// Inspect reports a shard that the database cannot have.
			if shard >= 0 && int(shard) < len(ends) {
				ends[shard] = logKey(seq)
			}
			return nil
		}); err != nil {
			return err
		}
		b, meta, err := r.identity(ctx, tx)
		if err != nil {
			return err
		}
		if begun, err := restore.Begin(b.History(), meta["isolated"] != "", epoch, fresh); begun || err != nil {
			return err
		}
		history := b.History().Restored(epoch, ends)
		if err := logposition.New(b.source, r.db.shards, history).Validate(); err != nil {
			return err
		}
		past, err := writeEpochs(history[:len(history)-1])
		if err != nil {
			return err
		}
		for key, value := range map[string]string{"epoch": epoch, "epochs": past, "isolated": epoch} {
			if _, err := tx.Exec(ctx, setMeta, key, value); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE urdr_grants SET paused=true,`+restartLane+`,
 grant_id=NULL,end_seq=NULL,issued_at=NULL,expires_at=NULL,catch_up=NULL`); err != nil {
			return err
		}
		subs, err := subscribers(ctx, tx)
		if err != nil || len(subs) == 0 {
			return err
		}
		return r.db.mark(ctx, tx, restore.Pause(subs...), subs...)
	})
}

// subscribers returns every name with a lane, a marker or a contract, sorted by
// name. The last two can outlive the lanes, and a marker without a lane can say
// that the subscriber runs. A damaged one only loses its handler version.
func subscribers(ctx context.Context, tx pgx.Tx) ([]restore.Subscriber, error) {
	rows, err := tx.Query(ctx, `SELECT name,max(handler_version) FROM urdr_grants GROUP BY name`)
	if err != nil {
		return nil, err
	}
	versions := map[string]uint64{}
	var name string
	var version uint64
	if _, err := pgx.ForEachRow(rows, []any{&name, &version}, func() error { versions[name] = version; return nil }); err != nil {
		return nil, err
	}
	rows, err = tx.Query(ctx, `SELECT key,value FROM urdr_cell_state WHERE shard=0 AND (starts_with(key,$1) OR starts_with(key,$2))`, cellstate.GenerationPrefix, cellstate.ContractPrefix)
	if err != nil {
		return nil, err
	}
	var e v.StateEntry_builder
	if _, err := pgx.ForEachRow(rows, []any{&e.Key, &e.Value}, func() error {
		var m cellstate.Marker
		if strings.HasPrefix(e.Key, cellstate.ContractPrefix) || cellstate.Decode(e.Build(), &m) != nil {
			m = cellstate.Marker{}
		}
		name := cellstate.ControlName(e.Key)
		versions[name] = max(versions[name], m.HandlerVersion)
		return nil
	}); err != nil {
		return nil, err
	}
	var subs []restore.Subscriber
	for _, name := range slices.Sorted(maps.Keys(versions)) {
		subs = append(subs, restore.Subscriber{Name: name, HandlerVersion: versions[name]})
	}
	return subs, nil
}

// inspectContracts finds a contract that is damaged, lost or not the one of the
// lanes. A processing ID is also a sign of a contract, because the first
// registration writes them together.
func inspectContracts(ctx context.Context, tx pgx.Tx, subs []restore.Subscriber, report *recovery.Report) ([]recovery.Problem, error) {
	rows, err := tx.Query(ctx, `SELECT DISTINCT name,contract_id,NOT unstarted FROM urdr_grants
 UNION ALL SELECT subscriber,processing_id,false FROM urdr_processors`)
	if err != nil {
		return nil, err
	}
	owners := map[string][]cellstate.Owner{}
	var name string
	var o cellstate.Owner
	if _, err := pgx.ForEachRow(rows, []any{&name, &o.ContractID, &o.Started}, func() error { owners[name] = append(owners[name], o); return nil }); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(owners)+len(subs))
	for _, s := range subs {
		keys = append(keys, cellstate.ContractKey(s.Name))
	}
	for name := range owners {
		keys = append(keys, cellstate.ContractKey(name))
	}
	stored, err := readState(ctx, tx, 0, keys)
	if err != nil {
		return nil, err
	}
	slices.Sort(keys)
	var out []recovery.Problem
	for _, key := range slices.Compact(keys) {
		name := cellstate.ControlName(key)
		err := cellstate.CheckOwners(name, stored[key], owners[name])
		if err == nil {
			err = cellstate.InspectWork(report, name, stored[key], workState(ctx, tx))
		}
		if err == nil || cellstate.Incompatible(err) {
			continue // Only a newer program can read the contract.
		}
		e, ok := errors.AsType[*connect.Error](err)
		if !ok {
			return nil, err
		}
		out = append(out, recovery.Problem{Check: "progress", Detail: e.Message()})
	}
	return out, nil
}

// inspectEmission checks what every write needs of the emission contract.
func (r recoveryStorage) inspectEmission(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `SELECT shard,version FROM urdr_emission WHERE shard>=0 AND shard<$1`, r.db.shards)
	if err != nil {
		return err
	}
	controls := make([]uint64, r.db.shards)
	var shard int16
	var version int64
	if _, err := pgx.ForEachRow(rows, []any{&shard, &version}, func() error { controls[shard] = uint64(version); return nil }); err != nil {
		return err
	}
	return emission.Inspect(emissionGet(ctx, tx, ""), controls...)
}

// Reconcile works through a cell in the epoch of Isolate, which nobody else can
// open.
func (r recoveryStorage) Reconcile(ctx context.Context, ledger recovery.ErasureLedger) error {
	b, meta, err := r.identity(ctx, r.db.pool)
	if err != nil {
		return err
	}
	if _, err := restore.NewReport(b.source, b.History(), meta["isolated"] != ""); err != nil {
		return err
	}
	c := &cell{binding: b, db: newStore(r.db.pool, newOptions([]Option{WithShards(r.db.shards)}))}
	c.db.bound.Store(b)
	c.emission = &emissionStore{c: c}
	return emission.Reconcile(ctx, c.emission, ledger)
}

func (r recoveryStorage) Inspect(ctx context.Context) (*recovery.Report, error) {
	var out *recovery.Report
	err := r.tx(ctx, func(tx pgx.Tx) error {
		b, meta, err := r.identity(ctx, tx)
		if err != nil {
			return err
		}
		out, err = r.inspect(ctx, tx, b, meta["isolated"] != "")
		return err
	})
	return out, err
}

func (r recoveryStorage) Resume(ctx context.Context, a recovery.Approval) error {
	// A serialization retry is part of this same opening attempt.
	activate := sync.OnceValue(func() error { return restore.Activate(ctx, r.epochs, a.Epoch) })
	return r.tx(ctx, func(tx pgx.Tx) error {
		b, meta, err := r.identity(ctx, tx)
		if err != nil {
			return err
		}
		var stored []byte
		if err := tx.QueryRow(ctx, `SELECT (SELECT value FROM urdr_meta WHERE key=$1)::bytea`, approvalKey(b.Epoch())).Scan(&stored); err != nil {
			return err
		}
		isolated := meta["isolated"] != ""
		if done, err := restore.Resumed(b.History(), isolated, stored, a); done || err != nil {
			return err
		}
		report, err := r.inspect(ctx, tx, b, isolated)
		if err != nil {
			return err
		}
		approval, err := restore.Approve(report, a)
		if err != nil {
			return err
		}
		if err := activate(); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, setMeta, approvalKey(b.Epoch()), string(approval)); err != nil {
			return err
		}
		if a.DropTimerLedger {
			marks, err := r.timerMarks(ctx, tx)
			if err != nil {
				return err
			}
			for j, mark := range marks {
				change, err := cellstate.DropTimerLedger(mark)
				if err != nil {
					return err
				}
				if change == nil {
					continue
				}
				if err := r.db.applyState(ctx, tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: []*v.StateChange{change}}.Build()); err != nil {
					return err
				}
			}
		}
		_, err = tx.Exec(ctx, `DELETE FROM urdr_meta WHERE key='isolated'`)
		return err
	})
}

// timerMarks returns the entry of TimerLedgerKey of each shard.
func (r recoveryStorage) timerMarks(ctx context.Context, tx pgx.Tx) ([]*v.StateEntry, error) {
	rows, err := tx.Query(ctx, `SELECT shard,version,value FROM urdr_cell_state WHERE key=$1 AND shard>=0 AND shard<$2`, cellstate.TimerLedgerKey, r.db.shards)
	if err != nil {
		return nil, err
	}
	marks := make([]*v.StateEntry, r.db.shards)
	var shard int16
	e := v.StateEntry_builder{Key: cellstate.TimerLedgerKey}
	_, err = pgx.ForEachRow(rows, []any{&shard, &e.Version, &e.Value}, func() error { marks[shard] = e.Build(); return nil })
	return marks, err
}

// Timers reads everything in one snapshot, in the order of the keys.
func (r recoveryStorage) Timers(ctx context.Context, visit func(recovery.CellTimer) error) error {
	return pgx.BeginTxFunc(ctx, r.db.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		b, meta, err := r.identity(ctx, tx)
		if err != nil {
			return err
		}
		if meta["isolated"] == "" {
			return restore.NotIsolated()
		}
		rows, err := tx.Query(ctx, `SELECT shard,key,value FROM urdr_cell_state WHERE starts_with(key,$1) ORDER BY shard,key COLLATE "C"`, cellstate.TimerPrefix)
		if err != nil {
			return err
		}
		var shard, last int16 = 0, -1
		var scan cellstate.TimerScan
		var e v.StateEntry_builder
		_, err = pgx.ForEachRow(rows, []any{&shard, &e.Key, &e.Value}, func() error {
			if shard != last {
				last, scan = shard, cellstate.TimerScan{Source: b.source, Visit: visit}
			}
			return scan.Entry(e.Build())
		})
		return err
	})
}

func (r recoveryStorage) inspect(ctx context.Context, tx pgx.Tx, b *binding, isolated bool) (*recovery.Report, error) {
	report, err := restore.NewReport(b.source, b.History(), isolated)
	if err != nil {
		return nil, err
	}
	var shards []int16
	var after, through []int64
	var epochs []string
	reached := make([]int64, r.db.shards)
	for _, e := range b.History()[:len(b.History())-1] {
		for j, end := range e.Ends {
			from := reached[j]
			seq, err := sequence(end)
			if err != nil {
				return nil, err
			}
			reached[j] = int64(seq)
			shards, after, through, epochs = append(shards, int16(j)), append(after, from), append(through, reached[j]), append(epochs, e.ID)
		}
	}
	// Each query counts the rows that contradict others. Before the Cell opens, its
	// epoch has no events, but RestoreWork notes there what a request has decided.
	for _, c := range []struct {
		name, detail, sql string
		args              []any
	}{
		{"log", "events outside the log of their epoch", `SELECT count(*) FROM urdr_events e WHERE NOT EXISTS (
 SELECT FROM unnest($1::int2[],$2::int8[],$3::int8[],$4::text[]) r(shard,after,through,epoch)
 WHERE r.shard=e.shard AND e.seq>r.after AND e.seq<=r.through AND r.epoch=e.epoch)`, []any{shards, after, through, epochs}},
		{"shards", "shards without a counter or beyond the shard count", `SELECT abs($1::int-count(*) FILTER (WHERE shard>=0 AND shard<$1))+count(*) FILTER (WHERE shard<0 OR shard>=$1)
 FROM urdr_shards`, []any{r.db.shards}},
		{"streams", "streams whose events are not versions 1 to the recorded version in log order", `SELECT count(*) FROM (
 SELECT stream_type,stream_id,count(*) n,min(version) low,max(version) high,bool_or(seq<=before) unordered FROM (
 SELECT stream_type,stream_id,version,seq,lag(seq) OVER (PARTITION BY shard,stream_type,stream_id ORDER BY version) before FROM urdr_events) o
 GROUP BY stream_type,stream_id) e
 FULL JOIN urdr_streams s ON s.stream_type=e.stream_type AND s.stream_id=e.stream_id
 WHERE s.version IS DISTINCT FROM coalesce(e.n,0) OR e.low<>1 OR e.high<>e.n OR e.unordered`, nil},
		{"deletions", "deleted streams that still have events", `SELECT count(*) FROM urdr_deleted d
 WHERE d.state='deleted' AND (EXISTS(SELECT FROM urdr_events e WHERE e.shard=d.shard AND e.stream_type=d.stream_type AND e.stream_id=d.stream_id)
 OR EXISTS(SELECT FROM urdr_streams s WHERE s.stream_type=d.stream_type AND s.stream_id=d.stream_id))`, nil},
		{"deletions", "shards without a control record for deletions", `SELECT $1::int-count(*) FROM urdr_deletions WHERE shard>=0 AND shard<$1`, []any{r.db.shards}},
		{"outcomes", "command outcomes that name events or versions that the log does not have", `SELECT count(DISTINCT c.key) FROM urdr_commands c
 CROSS JOIN LATERAL (VALUES (c.stream_type,c.stream_id,c.version,c.events,c.last_seq),(c.second_type,c.second_id,c.second_ver,c.second_events,c.second_seq)) w(type,id,version,events,seq)
 LEFT JOIN urdr_deleted d ON d.stream_type=w.type AND d.stream_id=w.id AND d.state<>'closed'
 LEFT JOIN urdr_streams s ON s.stream_type=w.type AND s.stream_id=w.id
 LEFT JOIN urdr_events e ON e.shard=s.shard AND e.stream_type=w.type AND e.stream_id=w.id AND e.version=w.version AND e.seq=w.seq AND e.epoch=c.epoch
 WHERE c.epoch<>ALL($1::text[]) AND (c.epoch<>$2 OR c.stream_type<>'') OR w.type<>'' AND d.stream_id IS NULL AND (w.version>coalesce(s.version,0) OR w.events>0 AND e.seq IS NULL)`, []any{epochs, b.Epoch()}},
		{"progress", "subscribers that run, hold a grant or are ahead of the log", `SELECT count(*) FROM urdr_grants g
 LEFT JOIN urdr_shards s ON s.shard=g.shard
 WHERE NOT g.paused OR g.grant_id IS NOT NULL OR s.seq IS NULL OR g.checkpoint>s.seq OR g.start_seq>s.seq`, nil},
	} {
		var n int64
		if err := tx.QueryRow(ctx, c.sql, c.args...).Scan(&n); err != nil {
			return nil, fmt.Errorf("postgres: check %s: %w", c.name, err)
		}
		if n > 0 {
			report.Problems = append(report.Problems, recovery.Problem{Check: c.name, Detail: fmt.Sprintf("%d %s", n, c.detail)})
		}
	}
	if err := tx.QueryRow(ctx, `SELECT coalesce(sum(seq),0)::int8 FROM urdr_shards`).Scan(&report.Events); err != nil {
		return nil, err
	}
	subs, err := subscribers(ctx, tx)
	if err != nil {
		return nil, err
	}
	for _, s := range subs {
		report.Subscribers = append(report.Subscribers, s.Name)
	}
	damaged, err := inspectContracts(ctx, tx, subs, report)
	if err != nil {
		return nil, err
	}
	report.Problems = append(report.Problems, damaged...)
	if err := r.inspectEmission(ctx, tx); err != nil {
		problem, err := restore.Damage("emission", err)
		if err != nil {
			return nil, err
		}
		report.Problems = append(report.Problems, problem)
	}
	missing, err := emission.InspectErasures(emissionGet(ctx, tx, ""), b.Epoch())
	if err != nil {
		problem, err := restore.Damage("emission", err)
		if err != nil {
			return nil, err
		}
		missing = []recovery.Problem{problem}
	}
	report.Problems = append(report.Problems, missing...)
	rows, err := tx.Query(ctx, `SELECT key,value FROM urdr_cell_state WHERE key LIKE $1`, cellstate.TimerPrefix+"%")
	if err != nil {
		return nil, err
	}
	var e v.StateEntry_builder
	_, err = pgx.ForEachRow(rows, []any{&e.Key, &e.Value}, func() error {
		n, err := cellstate.CountSchedules([]*v.StateEntry{e.Build()})
		report.Schedules += n
		return err
	})
	if err != nil {
		return nil, err
	}
	marks, err := r.timerMarks(ctx, tx)
	if err != nil {
		return nil, err
	}
	if report.TimerLedger, err = cellstate.ReadTimerLedger(marks); err != nil {
		problem, err := restore.Damage("schedules", err)
		if err != nil {
			return nil, err
		}
		report.Problems = append(report.Problems, problem)
	}
	return report, nil
}
