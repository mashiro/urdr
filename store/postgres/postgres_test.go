package postgres_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/coord/coordtest"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

type account struct{}

func (a account) Apply(*testv1.AccountEvent) account { return a }

func (account) Deposit(_ context.Context, cmd *testv1.DepositRequest) ([]*testv1.AccountEvent, error) {
	return urdr.Events(testv1.AccountEvent_builder{
		Deposited: testv1.Deposited_builder{Amount: cmd.GetAmount()}.Build(),
	}.Build()), nil
}

// A background projection must not pass an event whose transaction commits
// after a later-positioned event's.
func TestBackgroundProjectionDoesNotSkipALateCommit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := postgres.New(postgrestest.Pool(t))
	db := store.DB()
	app := urdr.New(store)
	accounts := urdr.NewStream[account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, account.Deposit)
	var mu sync.Mutex
	var seen []uint64
	seenSnapshot := func() []uint64 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(seen)
	}
	projection := urdr.NewBackground(app, "seen")
	urdr.On(projection, accounts, func(_ context.Context, _ *urdr.Writes, e urdr.Envelope[*testv1.AccountEvent]) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, e.Position)
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go app.Run(runCtx)

	// A transaction takes a position and stays open.
	late, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := proto.Marshal(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 1}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	var latePosition uint64
	if err := late.QueryRowContext(ctx, `
		INSERT INTO urdr_events (stream_type, stream_id, version, event, data)
		VALUES ('account', 'late', 1, 'deposited', $1) RETURNING position`, data).Scan(&latePosition); err != nil {
		t.Fatal(err)
	}

	// A later position commits first.
	res, err := deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "early", Amount: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if res.Position <= latePosition {
		t.Fatalf("command position %d, want after %d", res.Position, latePosition)
	}

	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if err := projection.Await(short, res.Position); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Await = %v, want the deadline: the projection must not pass the command's event while an earlier one is uncommitted", err)
	}
	if got := seenSnapshot(); len(got) != 0 {
		t.Fatalf("seen = %v before the earlier event committed", got)
	}

	// Committing announces the event, as Append does.
	if _, err := late.ExecContext(ctx, `SELECT pg_notify('urdr', '')`); err != nil {
		t.Fatal(err)
	}
	if err := late.Commit(); err != nil {
		t.Fatal(err)
	}
	long, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := projection.Await(long, res.Position); err != nil {
		t.Fatal(err)
	}
	if got, want := seenSnapshot(), []uint64{latePosition, res.Position}; !slices.Equal(got, want) {
		t.Errorf("seen = %v, want %v", got, want)
	}
}

// Migrating a database already up to date waits for no process writing
// to it: its ALTER TABLE and CREATE INDEX statements would, and deadlock
// with a running process's commands and timers.
func TestMigrateAgainWaitsForNoWriter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := postgrestest.Pool(t)
	if err := postgres.New(pool).Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err := writer.Exec(ctx, `LOCK TABLE urdr_events, urdr_commands, urdr_schedule, urdr_requests IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := postgres.New(pool).Migrate(short, nil); err != nil {
		t.Fatalf("Migrate while a transaction writes = %v, want it not to wait", err)
	}
}

func TestListenTellsWhatChanged(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	notices := make(chan coord.Notice, 16)
	go func() { _ = s.Listen(ctx, func(n coord.Notice) { notices <- n }) }()
	want := func(n coord.Notice) {
		t.Helper()
		for {
			select {
			case got := <-notices:
				if got == n {
					return
				}
			case <-ctx.Done():
				t.Fatalf("no notice %v", n)
			}
		}
	}
	want(coord.NoticeListening)

	ref := store.StreamRef{Type: "account", ID: "1"}
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "deposited", Data: []byte{}}}}}}, store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	want(coord.NoticeEvents)
	// A transaction running elsewhere on the server can hold the event back
	// for a moment.
	for {
		n, _, err := s.Advance(ctx, "p", 10, false, func(context.Context, *sql.Tx, []store.Record, *store.ProjectionVersion) ([]store.Statement, error) {
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	want(coord.NoticeAdvanced)
}

// A competing position committed after a round's read wins the CAS.
func TestAdvanceRollsBackQueuedWritesWhenThePositionMoves(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, `CREATE TABLE seen (position bigint PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	w := store.Write{Stream: store.StreamRef{Type: "account", ID: "1"}, Events: []store.NewEvent{{Case: "deposited", Data: []byte{1}}}}
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{w}}, store.Inline{}); err != nil {
		t.Fatal(err)
	}
	var applied bool
	for !applied {
		n, _, err := s.Advance(ctx, "p", 1, false, func(ctx context.Context, _ *sql.Tx, records []store.Record, _ *store.ProjectionVersion) ([]store.Statement, error) {
			applied = true
			pos := records[0].Position
			// Commit from another connection between the read and the CAS.
			_, err := s.DB().ExecContext(ctx, `INSERT INTO urdr_projections (name, tx_id, position)
				SELECT 'p', tx_id, position FROM urdr_events WHERE position = $1`, pos)
			return []store.Statement{{Query: `INSERT INTO seen VALUES ($1)`, Args: []any{pos}}}, err
		})
		if err != nil || n != 0 {
			t.Fatalf("Advance = %d, %v, want zero events and no error", n, err)
		}
	}
	var rows int
	if err := s.DB().QueryRowContext(ctx, `SELECT count(*) FROM seen`).Scan(&rows); err != nil || rows != 0 {
		t.Errorf("queued rows = %d, %v, want zero", rows, err)
	}
}

// A round that waited for the projection's lock while its tables were
// reset is passed the version the reset recorded, and reads from the
// first event: its statements begin once the lock is held.
func TestAdvanceReadsTheVersionRecordedWhileItWaited(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	ref := store.StreamRef{Type: "account", ID: "1"}
	if _, err := s.Append(ctx, store.Append{Writes: []store.Write{{Stream: ref, Events: []store.NewEvent{{Case: "deposited", Data: []byte{}}, {Case: "deposited", Data: []byte{}}}}}}, store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }}); err != nil {
		t.Fatal(err)
	}
	record := func(version int64) func(context.Context, *sql.Tx) error {
		return func(ctx context.Context, tx *sql.Tx) error {
			return s.SetProjectionVersion(ctx, tx, "p", store.ProjectionVersion{Version: version, Digest: fmt.Sprint(version)})
		}
	}
	if err := s.Reset(ctx, "p", nil, record(1)); err != nil {
		t.Fatal(err)
	}
	// Past the first event, with the first version. A transaction running
	// elsewhere on the server can hold the event back for a moment.
	for {
		n, _, err := s.Advance(ctx, "p", 1, true, func(_ context.Context, _ *sql.Tx, _ []store.Record, v *store.ProjectionVersion) ([]store.Statement, error) {
			if v == nil || v.Version != 1 {
				return nil, fmt.Errorf("the round was passed the version %+v, want 1", v)
			}
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	holding, release, reset := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		reset <- s.Reset(ctx, "p", nil, func(ctx context.Context, tx *sql.Tx) error {
			// The lock is held.
			close(holding)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return record(2)(ctx, tx)
		})
	}()
	select {
	case <-holding:
	case err := <-reset:
		t.Fatalf("Reset = %v before it held the lock", err)
	}
	type advanced struct {
		n       int
		version *store.ProjectionVersion
		first   uint64
		err     error
	}
	done := make(chan advanced, 1)
	go func() {
		var a advanced
		a.n, _, a.err = s.Advance(ctx, "p", 10, true, func(_ context.Context, _ *sql.Tx, records []store.Record, v *store.ProjectionVersion) ([]store.Statement, error) {
			a.version, a.first = v, records[0].Position
			return nil, nil
		})
		done <- a
	}()
	for {
		var waiting int
		if err := s.DB().QueryRowContext(ctx, `
			SELECT count(*) FROM pg_locks
			WHERE locktype = 'advisory' AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			break
		}
		select {
		case a := <-done:
			t.Fatalf("Advance = %d, %v while the reset held the lock", a.n, a.err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	close(release)
	if err := <-reset; err != nil {
		t.Fatalf("Reset: %v", err)
	}
	a := <-done
	if a.err != nil || a.n != 2 || a.first != 1 {
		t.Fatalf("Advance = %d events from %d, %v; want the 2 events from the first", a.n, a.first, a.err)
	}
	if a.version == nil || a.version.Version != 2 {
		t.Fatalf("the round was passed the version %+v, want the one the reset recorded", a.version)
	}
}

// listen runs the store's Listen until the test ends, and returns a way
// to wait for a notice.
func listen(t *testing.T, ctx context.Context, s *postgres.Store) func(coord.Notice) {
	t.Helper()
	notices := make(chan coord.Notice, 64)
	go func() { _ = s.Listen(ctx, func(n coord.Notice) { notices <- n }) }()
	want := func(n coord.Notice) {
		t.Helper()
		for {
			select {
			case got := <-notices:
				if got == n {
					return
				}
			case <-ctx.Done():
				t.Fatalf("no notice %v", n)
			}
		}
	}
	want(coord.NoticeListening)
	return want
}

// Scheduled commands and requests are announced once they commit, as
// events are.
func TestListenTellsOfSchedulesAndRequests(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	want := listen(t, ctx, s)
	if err := s.Schedule(ctx, store.Scheduled{Key: "k", Command: "c", Data: []byte{}, Due: time.Now()}); err != nil {
		t.Fatal(err)
	}
	want(coord.NoticeScheduled)
	if _, err := s.Request(ctx, store.Request{Kind: store.RequestRebuild, Name: "p"}); err != nil {
		t.Fatal(err)
	}
	want(coord.NoticeRequested)
}

// A commit no notification announces, as a process stopping before it
// sends one leaves, is noticed on the next poll. Not parallel: the poll
// notices any transaction on the server ending, as the parallel tests'
// would.
func TestListenNoticesAnUnannouncedCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	want := listen(t, ctx, s)
	if _, err := s.DB().ExecContext(ctx, `
		INSERT INTO urdr_events (stream_type, stream_id, version, event, data) VALUES ('account', '1', 1, 'deposited', '')`); err != nil {
		t.Fatal(err)
	}
	want(coord.NoticeListening)
}

func TestPurgeDeletesExpiredCommandIDs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// Binary google.rpc.Status with code 9 and message "no".
	rejection := []byte{8, 9, 18, 2, 110, 111}
	if err := s.Reject(ctx, store.Outcome{Key: "old", Streams: []store.StreamVersion{{Stream: store.StreamRef{Type: "a", ID: "1"}}}, Command: "c", Rejection: rejection}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(`UPDATE urdr_commands SET recorded_at = now() - interval '2 hours'`); err != nil {
		t.Fatal(err)
	}
	if err := s.Reject(ctx, store.Outcome{Key: "new", Streams: []store.StreamVersion{{Stream: store.StreamRef{Type: "a", ID: "1"}}}, Command: "c", Rejection: rejection}, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.Purge(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	var keys []string
	rows, err := s.DB().Query(`SELECT key FROM urdr_commands`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
	}
	if len(keys) != 1 || keys[0] != "new" {
		t.Errorf("kept %v, want only the unexpired id", keys)
	}
}

// A command put off many times waits an hour, rather than the delay
// overflowing.
func TestPutOffCapsTheDelay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.Schedule(ctx, store.Scheduled{Key: "k", Command: "c", Data: []byte{}, Due: time.Now().Add(-time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, `UPDATE urdr_schedule SET attempts = 100 WHERE key = 'k'`); err != nil {
		t.Fatal(err)
	}
	due, _, err := s.Due(ctx, 10)
	if err != nil || len(due) != 1 {
		t.Fatalf("due = %v, %v; want the command", due, err)
	}
	if err := s.PutOff(ctx, due[0]); err != nil {
		t.Fatal(err)
	}
	_, next, err := s.Due(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if next < 59*time.Minute || next > time.Hour {
		t.Errorf("next due in %v, want an hour", next)
	}
}

// A background projection whose handler fails on the database for a while
// (a deadlock, a lost connection) retries rather than stopping, and Status
// shows what it retries.
func TestBackgroundProjectionRetriesATransientFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	app := urdr.New(postgres.New(postgrestest.Pool(t)))
	accounts := urdr.NewStream[account, *testv1.AccountEvent](app, "account")
	deposit := urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, account.Deposit)
	var recovered atomic.Bool
	projection := urdr.NewBackground(app, "flaky")
	urdr.On(projection, accounts, func(context.Context, *urdr.Writes, urdr.Envelope[*testv1.AccountEvent]) error {
		if !recovered.Load() {
			return fmt.Errorf("writing: %w", &pgconn.PgError{Code: "40P01", Message: "deadlock detected"})
		}
		return nil
	})
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	urdrtest.Run(t, app)
	res, err := deposit.Execute(ctx, testv1.DepositRequest_builder{AccountId: "a", Amount: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, err := app.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if p := s.Projections[0]; p.Err != nil {
			if p.Stopped {
				t.Fatalf("the projection stopped on %v, want it retrying", p.Err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Status never showed the error being retried")
		}
		time.Sleep(10 * time.Millisecond)
	}
	recovered.Store(true)
	wait, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := projection.Await(wait, res.Position); err != nil {
		t.Fatalf("Await = %v, want the projection to retry past the deadlock", err)
	}
	if err := projection.Err(); err != nil {
		t.Errorf("Err = %v, want the projection running", err)
	}
}

func TestIsTransientIsTheDatabasesFailuresOnly(t *testing.T) {
	t.Parallel()
	s := new(postgres.Store)
	for _, c := range []struct {
		err  error
		want bool
	}{
		{fmt.Errorf("writing: %w", &pgconn.PgError{Code: "40P01"}), true},
		{&pgconn.PgError{Code: "08006"}, true},
		{&pgconn.PgError{Code: "23505"}, false},
		{&pgconn.PgError{Code: "53200"}, false}, // out of memory: the same batch fails again
		{fmt.Errorf("parsing: %w", io.ErrUnexpectedEOF), false},
		{context.DeadlineExceeded, false},
		{errors.New("a handler's own failure"), false},
	} {
		if got := s.IsTransient(c.err); got != c.want {
			t.Errorf("IsTransient(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}

// ReadLatest must leave out the events an open transaction holds back, so
// that reading after the last of them still reads them once it commits.
func TestReadLatestLeavesOutWhatAnOpenTransactionHoldsBack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	db := s.DB()
	insert := func(q interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
	}, id string) uint64 {
		t.Helper()
		var position uint64
		if err := q.QueryRowContext(ctx, `
			INSERT INTO urdr_events (stream_type, stream_id, version, event, data)
			VALUES ('account', $1, 1, 'deposited', '') RETURNING position`, id).Scan(&position); err != nil {
			t.Fatal(err)
		}
		return position
	}
	first := insert(db, "first")
	late, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	held := insert(late, "late")
	early := insert(db, "early")

	latest, err := s.ReadLatest(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	var after uint64
	for _, r := range latest {
		if r.Position != first {
			t.Fatalf("ReadLatest = %v, want only the event at %d while %d is uncommitted", latest, first, held)
		}
		after = r.Position
	}
	if err := late.Commit(); err != nil {
		t.Fatal(err)
	}
	var read []uint64
	for deadline := time.Now().Add(10 * time.Second); len(read) < 2; {
		if time.Now().After(deadline) {
			t.Fatalf("read %v after %d, want %d and %d", read, after, held, early)
		}
		records, _, err := s.ReadAfter(ctx, after, 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range records {
			if r.Position != first {
				read = append(read, r.Position)
			}
			after = r.Position
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !slices.Equal(read, []uint64{held, early}) {
		t.Errorf("read %v after the latest, want %d and %d", read, held, early)
	}
}

// Migrate refuses a database whose events or positions recorded
// transaction ids it has not reached, as a logical dump restored into
// another cluster has.
func TestMigrateRefusesTransactionIDsAhead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, table := range []string{"urdr_events", "urdr_gone", "urdr_projections"} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			s := postgres.New(postgrestest.Pool(t))
			if err := s.Migrate(ctx, nil); err != nil {
				t.Fatal(err)
			}
			ahead := `(pg_current_xact_id()::text::bigint + 1000000)::text::xid8`
			q := map[string]string{
				"urdr_events":      `INSERT INTO urdr_events (tx_id, stream_type, stream_id, version, event, data) VALUES (` + ahead + `, 'a', '1', 1, 'e', '')`,
				"urdr_gone":        `INSERT INTO urdr_gone (position, tx_id) VALUES (1, ` + ahead + `)`,
				"urdr_projections": `INSERT INTO urdr_projections (name, tx_id, position) VALUES ('p', ` + ahead + `, 1)`,
			}[table]
			if _, err := s.DB().ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
			if err := s.Migrate(ctx, nil); !errors.Is(err, postgres.ErrTxIDsBehind) {
				t.Errorf("Migrate = %v, want ErrTxIDsBehind", err)
			}
		})
	}
}

// Events are read in the order of their transaction ids as numbers, not as
// text: a follower behind when the ids gain a digit (999 to 1000) must not
// read the longer ids first and pass the shorter ones over.
func TestEventsAreReadInTransactionIDOrderWhenTheIDsGainADigit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// Transaction ids far below the cluster's, so under every horizon.
	var want []uint64
	for i, txID := range []string{"8", "9", "10", "11"} {
		var position uint64
		if err := s.DB().QueryRowContext(ctx, `
			INSERT INTO urdr_events (tx_id, stream_type, stream_id, version, event, data)
			VALUES ($1::xid8, 'account', 'a', $2, 'deposited', '') RETURNING position`, txID, i+1).Scan(&position); err != nil {
			t.Fatal(err)
		}
		want = append(want, position)
	}
	positions := func(records []store.Record) []uint64 {
		var got []uint64
		for _, r := range records {
			got = append(got, r.Position)
		}
		return got
	}

	records, _, err := s.ReadAfter(ctx, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	if got := positions(records); !slices.Equal(got, want) {
		t.Errorf("ReadAfter read %v, want %v", got, want)
	}
	if records, err = s.ReadLatest(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if got := positions(records); !slices.Equal(got, want[2:]) {
		t.Errorf("ReadLatest read %v, want %v", got, want[2:])
	}

	// Three at a time: reading the longer ids first would pass an event
	// over for good.
	var projected, reacted, replayed []uint64
	for {
		n, _, err := s.Advance(ctx, "projection", 3, false, func(_ context.Context, _ *sql.Tx, records []store.Record, _ *store.ProjectionVersion) ([]store.Statement, error) {
			projected = append(projected, positions(records)...)
			return nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
	}
	if !slices.Equal(projected, want) {
		t.Errorf("Advance applied %v, want %v", projected, want)
	}
	for {
		read, _, _, _, err := s.React(ctx, "reactor", "reactor", 3, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
			reacted = append(reacted, records[0].Position)
			return 1, nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if read == 0 {
			break
		}
	}
	if !slices.Equal(reacted, want) {
		t.Errorf("React reacted to %v, want %v", reacted, want)
	}
	err = s.Replay(ctx, "projection", []string{"account"}, nil, func(context.Context, *sql.Tx) error { return nil },
		func(_ context.Context, _ *sql.Tx, records []store.Record) error {
			replayed = append(replayed, positions(records)...)
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(replayed, want) {
		t.Errorf("Replay applied %v, want %v", replayed, want)
	}
}

// A timer's changes are ordered as reactors read their events, by
// transaction id first: a change from an event with a lower position whose
// transaction has the higher id is the later one.
func TestTimerChangesAreOrderedAsReactorsReadEvents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := postgres.New(postgrestest.Pool(t))
	if err := s.Migrate(ctx, nil); err != nil {
		t.Fatal(err)
	}
	// Transaction ids far below the cluster's: the event at the lower
	// position is in the later transaction.
	insert := func(txID string, version int) uint64 {
		var position uint64
		if err := s.DB().QueryRowContext(ctx, `
			INSERT INTO urdr_events (tx_id, stream_type, stream_id, version, event, data)
			VALUES ($1::xid8, 'account', $2, 1, 'deposited', '') RETURNING position`, txID, fmt.Sprint(version)).Scan(&position); err != nil {
			t.Fatal(err)
		}
		return position
	}
	later := insert("20", 1)
	earlier := insert("10", 2)
	change := func(position uint64, key string) {
		tx, err := s.DB().BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if err := s.ChangeTimer(ctx, tx, store.TimerChange{Timer: "timer", Position: position, Schedule: &store.Scheduled{
			Key: key, Command: "urdrtest.v1.DepositRequest", Data: []byte{}, Due: time.Now().Add(time.Hour)}}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	change(earlier, "earlier")
	change(later, "later")
	change(earlier, "earlier again") // a repeated reaction
	var key string
	if err := s.DB().QueryRowContext(ctx, `SELECT key FROM urdr_schedule WHERE timer = 'timer'`).Scan(&key); err != nil {
		t.Fatal(err)
	}
	if key != "later" {
		t.Errorf("the timer holds %q, want the later change", key)
	}
}

// A reactor under one of the store's Leases holds no lock of the
// database while it reacts, and another process that failed on the same
// event reports its failure just as the first records the event: the
// two take turns, so that the failure is not left recorded for an event
// the reactor has passed. The test holds the first's recording back, on
// the lock of the position's row, to have the report arrive in the
// middle of it.
func TestAFailureReportedWhileALeasedReactRecordsIsNotLeftBehind(t *testing.T) {
	t.Parallel()
	for _, writes := range []bool{false, true} {
		t.Run(fmt.Sprintf("writes=%v", writes), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			pool := postgrestest.Pool(t)
			leases := postgres.WithLeases(&coordtest.SharedLeases{})
			a, b := postgres.New(pool, leases), postgres.New(pool, leases)
			if err := a.Migrate(ctx, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := a.DB().ExecContext(ctx, `CREATE TABLE reacted (position bigint NOT NULL)`); err != nil {
				t.Fatal(err)
			}
			var positions []uint64
			for i := range uint64(2) {
				records, err := a.Append(ctx, store.Append{Writes: []store.Write{{Stream: store.StreamRef{Type: "account", ID: "1"}, Expected: i,
					Events: []store.NewEvent{{Case: "deposited", Data: []byte{}}}}}}, store.Inline{Tx: func(context.Context, *sql.Tx, []store.Record) error { return nil }})
				if err != nil {
					t.Fatal(err)
				}
				positions = append(positions, records[0].Position)
			}
			one := func(context.Context, []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
				return 1, nil, nil
			}
			// The position has its row, which the test locks. A
			// transaction running elsewhere on the server can hold the
			// events back for a moment.
			for {
				_, done, _, _, err := a.React(ctx, "racer", "racer", 1, one)
				if err != nil {
					t.Fatal(err)
				}
				if done == 1 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			for {
				records, _, err := a.ReadAfter(ctx, 0, 10)
				if err != nil {
					t.Fatal(err)
				}
				if len(records) == 2 {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			row, err := a.DB().BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = row.Rollback() }()
			if _, err := row.ExecContext(ctx, `SELECT name FROM urdr_projections WHERE name = $1 FOR UPDATE`, "racer"); err != nil {
				t.Fatal(err)
			}

			reacted := make(chan struct{})
			recorded := make(chan error, 1)
			go func() {
				_, _, _, _, err := b.React(ctx, "racer", "racer", 100, func(_ context.Context, records []store.Record) (int, func(context.Context, *sql.Tx) error, error) {
					defer close(reacted)
					if !writes {
						return len(records), nil, nil
					}
					return len(records), func(ctx context.Context, tx *sql.Tx) error {
						_, err := tx.ExecContext(ctx, `INSERT INTO reacted (position) VALUES ($1)`, int64(records[0].Position))
						return err
					}, nil
				})
				recorded <- err
			}()
			select {
			case <-reacted:
			case err := <-recorded:
				t.Fatalf("React returned %v before it reacted", err)
			case <-time.After(20 * time.Second):
				t.Fatal("React did not react to the events")
			}
			// The recording waits for the row.
			select {
			case err := <-recorded:
				t.Fatalf("React recorded while the position's row was locked: %v", err)
			case <-time.After(300 * time.Millisecond):
			}
			reported := make(chan error, 1)
			go func() {
				_, _, err := a.ReportFailure(ctx, "racer", store.Failure{Name: "racer", Position: positions[1], Error: "boom"})
				reported <- err
			}()
			// Time for the report to be made, if nothing makes it wait.
			time.Sleep(300 * time.Millisecond)
			if err := row.Rollback(); err != nil {
				t.Fatal(err)
			}
			if err := <-recorded; err != nil {
				t.Fatalf("React: %v", err)
			}
			if err := <-reported; err != nil {
				t.Fatalf("ReportFailure: %v", err)
			}
			if ok, err := a.Reached(ctx, "racer", positions[1]); err != nil || !ok {
				t.Fatalf("the reactor has not passed the event: %v, %v", ok, err)
			}
			failures, err := a.Failures(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(failures) != 0 {
				t.Errorf("the reactor is recorded as failing (%+v) on an event it has passed", failures)
			}
		})
	}
}
