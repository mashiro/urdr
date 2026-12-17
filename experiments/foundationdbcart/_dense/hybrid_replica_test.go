//go:build densesystem

package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/coalesce"
	"google.golang.org/protobuf/proto"
)

func TestHybridReplica(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, reader := pair(t, 1)
	ctx := t.Context()
	db := systemDB(t)
	replica := newReplica(t, g, db)
	out, err := g.CommitDecision(ctx, decision("x", "first", 0, 12))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	grant, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: replica.name}.Build())
	if err != nil || len(grant.GetRecords()) != 12 {
		t.Fatal(err)
	}
	if err := replica.save(ctx, grant.GetRecords()); err != nil {
		t.Fatal(err)
	}
	reader.now = func() time.Time { return time.Now().Add(lease + 2*skew) }
	replica = newReplica(t, reader, db)
	if n, err := replica.copyPage(ctx); err != nil || n != 12 {
		t.Fatal(n, err)
	}
	wait := v.PassedRequest_builder{Subscriber: replica.name, Token: out.GetToken()}.Build()
	if p, err := reader.Passed(ctx, wait); err != nil || !p.GetPassed() {
		t.Fatal(p, err)
	}
	out, err = g.CommitDecision(ctx, decision("x", "second", 12, 25))
	if err != nil {
		t.Fatal(err)
	}
	wait.SetToken(out.GetToken())
	if p, err := reader.Passed(ctx, wait); err != nil || p.GetPassed() {
		t.Fatal(p, err)
	}
	req := v.ReadHistoryRequest_builder{StreamId: "x"}.Build()
	expected, err := g.ReadHistory(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	reader.replica = replica.read
	check := func(hits int) {
		t.Helper()
		replica.hits.Store(0)
		got, err := reader.ReadHistory(ctx, req)
		if err != nil || !proto.Equal(got, expected) || replica.hits.Load() != int64(hits) {
			t.Fatal(err, replica.hits.Load(), hits)
		}
	}
	check(12)
	// A matched prefix is used directly. A wrong stamp must go back to FDB.
	copies := replica.read(ctx, "x", 0, pageSize)
	if len(copies) != 12 {
		t.Fatal(len(copies))
	}
	copies[2].SetPosition(copies[1].GetPosition())
	reader.replica = func(context.Context, string, uint64, int) map[uint64]*v.ClusterRecord { return copies }
	merged, err := reader.ReadHistory(ctx, req)
	if err != nil || !proto.Equal(merged, expected) || merged.GetRecords()[0] != copies[1] || merged.GetRecords()[1] == copies[2] {
		t.Fatal("wrong replica selection", err)
	}
	reader.replica = replica.read
	if n, err := replica.copyPage(ctx); err != nil || n != 25 {
		t.Fatal(n, err)
	}
	check(32)
	if _, err := db.Exec(ctx, "UPDATE history_copy SET body=decode('00','hex') WHERE source=$1 AND version=1", g.source); err != nil {
		t.Fatal(err)
	}
	check(0)
	db.Close()
	check(0)
}

type historyReplica struct {
	writers         *coalesce.Group[[]*v.ClusterRecord]
	batches, grants atomic.Int64
	observe         func(copySample)
	tail            *recentEvents
	g               *gateway
	db              *pgxpool.Pool
	name            string
	hits            atomic.Int64
	bulk            bool
	scope           int64
}

func newReplica(t *testing.T, g *gateway, db *pgxpool.Pool) *historyReplica {
	t.Helper()
	_, err := db.Exec(t.Context(), `CREATE TABLE IF NOT EXISTS history_copy(
 source text, stream text, version bigint, position text, kind text NOT NULL, body bytea NOT NULL,
 PRIMARY KEY(source,stream,version), UNIQUE(source,position))`)
	if err != nil {
		t.Fatal(err)
	}
	return &historyReplica{g: g, db: db, name: "history-copy"}
}

// newCompactReplica interns each source once in this application's
// projection. The public record retains its complete scoped token.
func newCompactReplica(t *testing.T, g *gateway, db *pgxpool.Pool) *historyReplica {
	t.Helper()
	ctx := t.Context()
	if _, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS history_sources(
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text UNIQUE NOT NULL);
 CREATE TABLE IF NOT EXISTS compact_history(
 source bigint, stream text, version bigint, position bytea NOT NULL, kind text NOT NULL, body bytea NOT NULL,
 PRIMARY KEY(source,stream,version), UNIQUE(source,position))`); err != nil {
		t.Fatal(err)
	}
	r := &historyReplica{g: g, db: db, name: "compact-history-copy"}
	err := db.QueryRow(ctx, `INSERT INTO history_sources(name) VALUES($1)
 ON CONFLICT(name) DO UPDATE SET name=excluded.name RETURNING id`, g.source).Scan(&r.scope)
	if err != nil || r.scope <= 0 {
		t.Fatal(r.scope, err)
	}
	return r
}

// table returns only static identifiers, never a supplied name.
func (r *historyReplica) table() string {
	if r.scope > 0 {
		return "compact_history"
	}
	return "history_copy"
}

func (r *historyReplica) sourceKey() any {
	if r.scope > 0 {
		return r.scope
	}
	return r.g.source
}

// groupCopies limits the SQL pool used by independent delivery workers.
// The coalescer retries failed groups separately. ACK stays per grant.
func (r *historyReplica) groupCopies(writers int) {
	r.writers = coalesce.New(5*time.Second, coalesce.Limits{Writers: writers, MaxConns: r.db.Stat().MaxConns()}, r.savePages)
}

func (r *historyReplica) savePages(ctx context.Context, pages [][]*v.ClusterRecord) error {
	r.batches.Add(1)
	r.grants.Add(int64(len(pages)))
	if len(pages) == 1 {
		return r.save(ctx, pages[0])
	}
	return r.save(ctx, slices.Concat(pages...))
}

func (r *historyReplica) persist(ctx context.Context, records []*v.ClusterRecord) error {
	if r.writers == nil {
		return r.save(ctx, records)
	}
	_, err := r.writers.Do(ctx, r.name, records)
	return err
}

// save commits the grant before ACK. A repeated delivery must agree byte for byte.
func (r *historyReplica) save(ctx context.Context, records []*v.ClusterRecord) error {
	rows := make([][]any, len(records))
	for i, rec := range records {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(rec)
		if err != nil {
			return err
		}
		hash := sha256.Sum256(data)
		var position any = rec.GetPosition()
		if r.scope > 0 {
			j := r.g.shard(rec.GetStreamId())
			stamp, e := r.g.stamp(j, rec.GetPosition())
			if e != nil {
				return e
			}
			position = append([]byte{byte(j)}, stamp.Bytes()...)
		}
		rows[i] = []any{r.sourceKey(), rec.GetStreamId(), rec.GetVersion(), position, rec.GetEvent().GetEventCase(), append(hash[:], data...)}
	}
	if r.bulk {
		// COPY is atomic. A unique collision may be redelivery after a lost ACK.
		n, err := r.db.CopyFrom(ctx, pgx.Identifier{r.table()}, []string{"source", "stream", "version", "position", "kind", "body"}, pgx.CopyFromRows(rows))
		if err == nil {
			if n != int64(len(records)) {
				return gap()
			}
			return nil
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			return err
		}
	}
	return pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		var batch pgx.Batch
		for _, row := range rows {
			batch.Queue(`INSERT INTO `+r.table()+` AS saved VALUES($1,$2,$3,$4,$5,$6)
 ON CONFLICT(source,stream,version) DO UPDATE SET body=excluded.body
 WHERE saved.body=excluded.body AND saved.position=excluded.position
 AND saved.kind=excluded.kind`, row...)
		}
		results := tx.SendBatch(ctx, &batch)
		defer results.Close()
		for range records {
			tag, err := results.Exec()
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return gap()
			}
		}
		return results.Close()
	})
}

func (r *historyReplica) copyPage(ctx context.Context) (int, error) {
	return r.copyFrom(ctx, -1, nil)
}

func (r *historyReplica) copyFrom(ctx context.Context, assigned int, pending **v.PullResponse) (int, error) {
	start := time.Now()
	var p *v.PullResponse
	var err error
	if pending != nil && *pending != nil {
		p = *pending
		*pending = nil
	} else {
		p, err = r.g.pull(ctx, v.PullRequest_builder{Subscriber: r.name}.Build(), assigned)
	}
	pulled := time.Now()
	if err != nil {
		return 0, copyError("pull", err)
	}
	if len(p.GetRecords()) == 0 {
		if r.observe != nil {
			r.observe(copySample{start, pulled, pulled, pulled, 0})
		}
		return 0, nil
	}
	if err := r.persist(ctx, p.GetRecords()); err != nil {
		return 0, copyError("save", err)
	}
	if r.tail != nil {
		for _, rec := range p.GetRecords() {
			r.tail.put(rec)
		}
	}
	saved := time.Now()
	next, err := r.g.ack(ctx, v.AckRequest_builder{Subscriber: r.name, GrantId: p.GetGrantId()}.Build(), pending != nil)
	if err == nil && pending != nil && len(next.GetRecords()) != 0 {
		*pending = next
	}
	if r.observe != nil && err == nil {
		r.observe(copySample{start, pulled, saved, time.Now(), len(p.GetRecords())})
	}
	if err != nil {
		return 0, copyError("ack", err)
	}
	return len(p.GetRecords()), nil
}

// read prefetches immutable records outside the FDB retry loop.
func (r *historyReplica) read(ctx context.Context, id string, after uint64, limit int) map[uint64]*v.ClusterRecord {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	rows, err := r.db.Query(ctx, "SELECT body FROM "+r.table()+" WHERE source=$1 AND stream=$2 AND version>$3 ORDER BY version LIMIT $4", r.sourceKey(), id, after, limit)
	if err != nil {
		return nil
	}
	defer rows.Close()
	copies := make(map[uint64]*v.ClusterRecord)
	for rows.Next() {
		var data []byte
		if rows.Scan(&data) != nil {
			return nil
		}
		rec := new(v.ClusterRecord)
		if proto.Unmarshal(checkedBody(data), rec) != nil || !rec.HasEvent() {
			return nil
		}
		copies[rec.GetVersion()] = rec
	}
	if rows.Err() != nil {
		return nil
	}
	r.hits.Add(int64(len(copies)))
	return copies
}

func TestHybridPausedAcrossBlocks(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, r := pair(t, 1)
	ctx := t.Context()
	db := systemDB(t)
	replica := newReplica(t, g, db)
	r.replica = replica.read
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	for i := range 72 {
		if _, err := g.CommitDecision(ctx, hybridDecision(1, i)); err != nil {
			t.Fatal(err)
		}
		if i == 20 {
			if n, err := replica.copyPage(ctx); err != nil || n != 21 {
				t.Fatal(n, err)
			}
		}
	}
	check := func() {
		t.Helper()
		for _, after := range []uint64{0, 1, 19, 21, 31, 32, 33, 61, 63, 64, 71, 72} {
			req := v.ReadHistoryRequest_builder{StreamId: "1", AfterVersion: after}.Build()
			want, err := g.ReadHistory(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			got, err := r.ReadHistory(ctx, req)
			if err != nil || !proto.Equal(want, got) {
				t.Fatal(after, err)
			}
		}
	}
	check()
	for _, want := range []int{32, 19, 0} {
		if n, err := replica.copyPage(ctx); err != nil || n != want {
			t.Fatal(n, err)
		}
		check()
	}
}

func TestHybridWindow(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, r := pair(t, 1)
	ctx := t.Context()
	replica := newReplica(t, g, systemDB(t))
	r.replica = replica.read
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	for i := range 300 {
		if _, err := g.CommitDecision(ctx, hybridDecision(2, i)); err != nil {
			t.Fatal(err)
		}
		if i == 126 {
			for _, n := range []int{32, 32, 32, 31} {
				if got, err := replica.copyPage(ctx); err != nil || got != n {
					t.Fatal(got, err)
				}
			}
		}
	}
	req := v.ReadHistoryRequest_builder{StreamId: "2", AfterVersion: 13}.Build()
	counter := &readCounter{Transactor: r.db}
	r.db = counter
	first, err := r.readWindow(ctx, req, 256)
	if err != nil || len(first.GetRecords()) != 256 || first.GetThroughVersion() != 300 || replica.hits.Load() != 114 {
		t.Fatal(err, len(first.GetRecords()), replica.hits.Load())
	}
	// From version 14 to 269 inclusive, SQL supplies 114 records.
	if counter.points != 1+142 || counter.ranges != 1 {
		t.Fatal("partial", counter.points, counter.ranges)
	}
	r.replica = nil
	want, err := r.readWindow(ctx, req, 256)
	if err != nil || !proto.Equal(want, first) || counter.points != 257 || counter.ranges != 1 {
		t.Fatal("offline", counter.points, counter.ranges, err)
	}
	for range 5 {
		if got, err := replica.copyPage(ctx); err != nil || got != 32 {
			t.Fatal(got, err)
		}
	}
	r.replica = replica.read
	full, err := r.readWindow(ctx, req, 256)
	if err != nil || !proto.Equal(full, first) || counter.points != 1 || counter.ranges != 1 {
		t.Fatal("covered", counter.points, counter.ranges, err)
	}
	if _, err := g.CommitDecision(ctx, hybridDecision(2, 300)); err != nil {
		t.Fatal(err)
	}
	req.SetAfterVersion(269)
	req.SetThroughVersion(first.GetThroughVersion())
	last, err := r.readWindow(ctx, req, 256)
	if err != nil || len(last.GetRecords()) != 31 {
		t.Fatal(err, len(last.GetRecords()))
	}
	for i, rec := range append(first.GetRecords(), last.GetRecords()...) {
		if rec.GetVersion() != uint64(i+14) || !proto.Equal(rec.GetEvent(), hybridDecision(2, i+13).GetEvents()[0]) {
			t.Fatal(i)
		}
	}
}

func TestHybridBulkCopy(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	g, _ := pair(t, 1)
	ctx := t.Context()
	r := newReplica(t, g, systemDB(t))
	r.bulk = true
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision("x", "first", 0, 3)); err != nil {
		t.Fatal(err)
	}
	p, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: r.name}.Build())
	if err != nil || len(p.GetRecords()) != 3 {
		t.Fatal(err)
	}
	records := p.GetRecords()
	if err := r.save(ctx, records[1:2]); err != nil {
		t.Fatal(err)
	}
	bad := proto.CloneOf(records[1])
	bad.GetEvent().SetData([]byte("bad"))
	if err := r.save(ctx, []*v.ClusterRecord{records[0], bad, records[2]}); err == nil {
		t.Fatal("conflicting redelivery")
	}
	if rows := r.read(ctx, "x", 0, pageSize); len(rows) != 1 || !proto.Equal(rows[2], records[1]) {
		t.Fatal("partial grant", rows)
	}
	for range 2 {
		if err := r.save(ctx, records); err != nil {
			t.Fatal(err)
		}
	}
	if rows := r.read(ctx, "x", 0, pageSize); len(rows) != 3 {
		t.Fatal(rows)
	}
}

func TestHybridTail(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, r := pair(t, 1)
	ctx := t.Context()
	replica := newReplica(t, g, systemDB(t))
	r.tail = new(recentEvents)
	replica.tail = r.tail
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	lookup := func(n uint64, hits int64) {
		t.Helper()
		req := v.LookupDecisionRequest_builder{StreamId: "x", CommandId: "read", Command: "add"}.Build()
		req.SetHistoryAfterVersion(n - 1)
		p, err := r.LookupDecision(ctx, req)
		if err != nil || len(p.GetHistory().GetRecords()) != 1 || p.GetHistory().GetRecords()[0].GetVersion() != n || r.tail.hits.Load() != hits {
			t.Fatal(n, err, r.tail.hits.Load())
		}
	}
	for i := range 3 {
		if _, err := g.CommitDecision(ctx, decision("x", string(rune('a'+i)), uint64(i), 1)); err != nil {
			t.Fatal(err)
		}
		lookup(uint64(i+1), int64(i))
		if n, err := replica.copyPage(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		lookup(uint64(i+1), int64(i+1))
	}
	// Simulate a foreign stream incarnation with the same ID and version.
	rec := v.ClusterRecord_builder{StreamId: "x", Version: 3, Position: "foreign", Event: decision("x", "k", 0, 1).GetEvents()[0]}.Build()
	r.tail.put(rec)
	lookup(3, 3)
}

// Count logical FDB reads, independent of how many batches the binding sends.
type readCounter struct {
	fdb.Transactor
	points, ranges int
}
type countedRead struct {
	fdb.ReadTransaction
	counter *readCounter
}

func (c *readCounter) ReadTransact(fn func(fdb.ReadTransaction) (any, error)) (any, error) {
	return c.Transactor.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		c.points, c.ranges = 0, 0
		return fn(countedRead{tx, c})
	})
}
func (r countedRead) Get(key fdb.KeyConvertible) fdb.FutureByteSlice {
	r.counter.points++
	return r.ReadTransaction.Get(key)
}
func (r countedRead) GetRange(bounds fdb.Range, options fdb.RangeOptions) fdb.RangeResult {
	r.counter.ranges++
	return r.ReadTransaction.GetRange(bounds, options)
}

func TestHybridAuditPage(t *testing.T) {
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	t.Setenv("FDB_HYBRID", "1")
	g, _ := pair(t, 1)
	for i := range 34 {
		for _, id := range []string{"a", "b"} {
			if _, err := g.CommitDecision(t.Context(), decision(id, strconv.Itoa(i), uint64(i), 1)); err != nil {
				t.Fatal(err)
			}
		}
	}
	counter := &readCounter{Transactor: g.db}
	_, err := counter.ReadTransact(func(tx fdb.ReadTransaction) (any, error) { return g.stampedPage(tx, 0, "", 68, true) })
	if err != nil || counter.points != 2 || counter.ranges != 3 {
		t.Fatal(err, counter.points, counter.ranges)
	}
}

func TestHybridCopyError(t *testing.T) {
	cause := fdb.Error{Code: 1020}
	wrapped := connect.NewError(connect.CodeUnavailable, "storage outcome unresolved").WithCause(cause)
	err := copyError("pull", wrapped)
	if !errors.Is(err, cause) || !strings.Contains(err.Error(), "pull FDB 1020") || connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
	unrelated := errors.New("save failed")
	if !errors.Is(copyError("save", unrelated), unrelated) {
		t.Fatal("lost SQL failure")
	}
}

func copyError(phase string, err error) error {
	var cause fdb.Error
	if errors.As(err, &cause) {
		return fmt.Errorf("%s FDB %d: %w", phase, cause.Code, err)
	}
	return fmt.Errorf("%s: %w", phase, err)
}

// verifySQL checks every saved row directly, including carts never read
// after creation. A history read could conceal a bad SQL row via FDB.
func (r *historyReplica) verifySQL(ctx context.Context, fresh, streams int, tokens []string, event func(int, int) *v.DecidedEvent) error {
	rows, err := r.db.Query(ctx, "SELECT stream,version,position,kind,body FROM "+r.table()+" WHERE source=$1", r.sourceKey())
	if err != nil {
		return err
	}
	defer rows.Close()
	seen := make([]bool, len(tokens))
	count := 0
	for rows.Next() {
		var id, kind string
		var pos, body []byte
		var version int64
		if err := rows.Scan(&id, &version, &pos, &kind, &body); err != nil {
			return err
		}
		i, err := strconv.Atoi(id)
		if err != nil || i < 0 || i >= fresh || strconv.Itoa(i) != id || version < 1 || version > int64(len(tokens)) || version > 1 && i >= streams {
			return gap()
		}
		idx := i
		if version > 1 {
			idx = fresh + (int(version)-2)*streams + i
		}
		if idx < 0 || idx >= len(tokens) || seen[idx] {
			return gap()
		}
		rec := new(v.ClusterRecord)
		if proto.Unmarshal(checkedBody(body), rec) != nil || rec.GetStreamId() != id || rec.GetVersion() != uint64(version) || rec.GetPosition() != tokens[idx] || !rec.HasEvent() || rec.GetEvent().GetEventCase() != kind || !proto.Equal(rec.GetEvent(), event(i, int(version)-1)) {
			return fmt.Errorf("SQL body mismatch for %s at %d", id, version)
		}
		want := tokens[idx]
		if r.scope > 0 {
			j := r.g.shard(id)
			stamp, err := r.g.stamp(j, want)
			if err != nil {
				return err
			}
			want = string(append([]byte{byte(j)}, stamp.Bytes()...))
		}
		if string(pos) != want {
			return fmt.Errorf("SQL position mismatch for %s at %d", id, version)
		}
		seen[idx] = true
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != len(tokens) {
		return fmt.Errorf("SQL rows %d, expected %d", count, len(tokens))
	}
	return nil
}
