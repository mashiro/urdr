package foundationdb

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/remotetest"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/tests/viewtest"
)

// The version of the ahead cluster is far beyond the other one, so that a
// backup of the base cluster can be restored there.
const (
	baseCluster  = "/tmp/4500.cluster"
	aheadCluster = "/tmp/4501.cluster"
)

// fdbStorage is a domain whose source has the same name.
type fdbStorage struct {
	t      *testing.T
	file   string
	domain string
	shards int
	copies *int
	epochs recovery.EpochRegistry
	// retention is that of the outcomes, or 0 to keep them.
	retention time.Duration
	// ahead is the clock of the purge, which runs ahead so that no grant ends.
	ahead *testClock
}

func newFDBStorage(t *testing.T, shards int) fdbStorage {
	fdbtest.RequireClusters(t)
	return fdbStorage{t: t, file: baseCluster, domain: rand.Text(), shards: shards, copies: new(int), epochs: recovery.EpochDirectory(t.TempDir()), ahead: newTestClock(time.Now())}
}

func (s fdbStorage) Open(context.Context) (urdr.Cell, error) {
	c, err := OpenDomain(s.file, s.domain, s.domain, s.shards, WithOutcomeRetention(s.retention))
	if err != nil {
		return nil, err
	}
	s.t.Cleanup(func() { _ = c.Close() })
	return c, nil
}

func (s fdbStorage) Recover(ctx context.Context) (recovery.Storage, error) {
	return OpenDomainRecovery(ctx, s.file, s.domain, s.domain, s.shards, s.epochs)
}

func (s fdbStorage) gateway(t *testing.T) *gateway {
	t.Helper()
	g, err := openGateway(s.file, s.domain, s.domain, s.shards)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func (s fdbStorage) cell(t *testing.T) urdr.Cell {
	t.Helper()
	c, err := s.Open(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (s fdbStorage) edit(t *testing.T, fn func(fdb.Transaction)) {
	t.Helper()
	db, err := fdb.OpenDatabase(s.file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Transact(func(tx fdb.Transaction) (any, error) { fn(tx); return nil, nil }); err != nil {
		t.Fatal(err)
	}
}

// ranges are everything that belongs to the domain.
func (s fdbStorage) ranges() []fdb.KeyRange {
	out := []fdb.KeyRange{tupleRange(tuple.Tuple{"dense", "source", s.domain}.Pack())}
	for _, prefix := range []tuple.Tuple{{[]byte(s.domain)}, {"audit", s.domain}, {"audit_cut", s.domain}, {"dense", "layout", s.domain}, {"dense", "identity", s.domain},
		{"dense", "history", s.domain}, {"dense", "fence", s.domain}, {"dense", "approval", s.domain}} {
		out = append(out, tupleRange(prefix.Pack()))
	}
	return out
}

// Backup restores the first copy in the ahead cluster and the next one in
// place, because a cluster holds a source once.
func (s fdbStorage) Backup(t *testing.T) func() celltest.Storage {
	restore := s.backup(t)
	return func() celltest.Storage {
		file := s.file
		if *s.copies == 0 {
			file = aheadCluster
		}
		*s.copies++
		return restore(file)
	}
}

func (s fdbStorage) backup(t *testing.T) func(file string) fdbStorage {
	t.Helper()
	var rows []fdb.KeyValue
	s.edit(t, func(tx fdb.Transaction) {
		rows = nil
		for _, r := range s.ranges() {
			rows = append(rows, tx.GetRange(r, fdb.RangeOptions{}).GetSliceOrPanic()...)
		}
	})
	return func(file string) fdbStorage {
		t.Helper()
		copied := s
		copied.t, copied.file = t, file
		copied.edit(t, func(tx fdb.Transaction) {
			for _, r := range copied.ranges() {
				tx.ClearRange(r)
			}
			for _, row := range rows {
				tx.Set(row.Key, row.Value)
			}
		})
		return copied
	}
}

func approval(r *recovery.Report) recovery.Approval {
	a := recovery.Approval{Epoch: r.Epoch, Digest: r.Digest(), Operator: "test", Evidence: map[recovery.Question]string{}}
	for _, q := range r.Questions {
		a.Evidence[q] = "known"
	}
	return a
}

func (s fdbStorage) isolate(t *testing.T) (recovery.Storage, *recovery.Report) {
	t.Helper()
	r, err := s.Recover(t.Context())
	if err == nil {
		err = r.Isolate(t.Context(), recovery.NewEpoch())
	}
	if err != nil {
		t.Fatal(err)
	}
	report, err := r.Inspect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return r, report
}

func (s fdbStorage) restart(t *testing.T) {
	t.Helper()
	r, report := s.isolate(t)
	if err := r.Resume(t.Context(), approval(report)); err != nil {
		t.Fatal(err)
	}
}

func (s fdbStorage) Expire() bool {
	s.t.Helper()
	g, err := openGatewayWithOptions(s.file, s.domain, s.domain, s.shards, WithOutcomeRetention(s.retention))
	if err != nil {
		s.t.Fatal(err)
	}
	s.ahead.Add(cellatomic.EffectRecheck + cellatomic.ClockSkew + time.Second)
	g.setClock(s.ahead.Now)
	if _, err := g.PurgeExpiredOutcomes(s.t.Context(), 0); err != nil {
		s.t.Fatal(err)
	}
	return s.retention > 0
}

func (s fdbStorage) Lose(name string) bool {
	s.t.Helper()
	g := s.gateway(s.t)
	s.edit(s.t, func(tx fdb.Transaction) {
		tx.Clear(g.key(0, "started", name))
		for j := range g.shards {
			tx.Clear(g.key(j, "lane", name))
		}
	})
	return true
}

func TestRestoredCollection(t *testing.T) {
	celltest.RunRestoredCollection(t, func(t *testing.T, retention time.Duration) celltest.ExpiringStorage {
		s := newFDBStorage(t, 4)
		s.retention = retention
		return s
	})
}

func TestRestore(t *testing.T) {
	remotetest.RunRestore(t, func(t *testing.T) celltest.Storage { return newFDBStorage(t, 4) })
}

func TestTrackedViewBranches(t *testing.T) {
	viewtest.RunBranches(t, false, func(t *testing.T) celltest.Storage { return newFDBStorage(t, 4) })
}

func TestTokenExpiry(t *testing.T) {
	const lifetime = 2 * time.Second
	remotetest.CheckTokenExpiry(t, lifetime, func(t *testing.T) (urdr.Cell, error) {
		s := newFDBStorage(t, 2)
		return OpenDomain(s.file, s.domain, s.domain, s.shards, WithTokenLifetime(lifetime))
	})
}

// A backup of a cluster that is ahead has stamps that the other cluster would
// give to later events.
func TestRestoreToAnOlderCluster(t *testing.T) {
	s := newFDBStorage(t, 2)
	s.file = aheadCluster
	ctx := t.Context()
	if _, err := s.gateway(t).CommitDecision(ctx, decision("a", "one", 0, 1)); err != nil {
		t.Fatal(err)
	}
	copied := s.backup(t)(baseCluster)
	for _, state := range []string{"restored", "isolated"} {
		if _, err := copied.Open(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatalf("opened a %s domain: %v", state, err)
		}
		if state == "restored" {
			r, report := copied.isolate(t)
			if len(report.Problems) != 1 || report.Problems[0].Check != "version" || !strings.Contains(report.Problems[0].Detail, "advanceversion") {
				t.Fatalf("problems %+v", report.Problems)
			}
			if err := r.Resume(ctx, approval(report)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatal("resumed:", err)
			}
		}
	}
}

// Isolate can stop after the transaction that fences the writers.
func TestInterruptedIsolate(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	g := s.gateway(t)
	if _, err := g.CommitDecision(ctx, decision("a", "one", 0, 2)); err != nil {
		t.Fatal(err)
	}
	epoch := recovery.NewEpoch()
	if ok, err := s.epochs.Reserve(ctx, epoch); err != nil || !ok {
		t.Fatal("reserve", err)
	}
	if _, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*bool, error) { return g.startEpoch(tx, epoch, true) }); err != nil {
		t.Fatal(err)
	}
	if _, err := g.CommitDecision(ctx, decision("a", "two", 2, 1)); !cellatomic.IsRestored(err) {
		t.Fatal("a writer of the ended epoch:", err)
	}
	if _, err := s.Open(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("opened:", err)
	}
	r, err := s.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Inspect(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "interrupted") || !strings.Contains(err.Error(), epoch) {
		t.Fatal("inspected:", err)
	}
	if err := r.Isolate(ctx, recovery.NewEpoch()); connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), epoch) {
		t.Fatal("isolated in a third epoch:", err)
	}
	if err := r.Isolate(ctx, epoch); err != nil {
		t.Fatal(err)
	}
	report, err := r.Inspect(ctx)
	if err != nil || len(report.Problems) != 0 || report.Events != 2 || report.Epoch != epoch || report.Previous != g.log.Epoch() {
		t.Fatalf("report %+v, %v", report, err)
	}
	if err := r.Resume(ctx, approval(report)); err != nil {
		t.Fatal(err)
	}
	s.gateway(t)
}

func (s fdbStorage) pulls(t *testing.T, name string, want int) {
	t.Helper()
	g := s.gateway(t)
	if err := g.Audit(t.Context()); err != nil {
		t.Fatal(err)
	}
	d, err := g.PullDelivery(t.Context(), v.PullDeliveryRequest_builder{Subscriber: name}.Build())
	if n := len(d.GetGrant().GetRecords()); err != nil || n != want {
		t.Fatalf("%s got %d events, %v; want %d", name, n, err, want)
	}
}

func startList(t *testing.T, g *gateway) {
	t.Helper()
	if _, err := g.StartSubscriber(t.Context(), v.StartSubscriberRequest_builder{Subscriber: "list"}.Build()); err != nil {
		t.Fatal(err)
	}
}

func resumeList(t *testing.T, g *gateway) {
	t.Helper()
	if _, err := g.PauseSubscriber(t.Context(), v.PauseSubscriberRequest_builder{Subscriber: "list"}.Build()); err != nil {
		t.Fatal(err)
	}
}

// The start record and the marker of a subscriber outlive its lanes. An approved
// subscriber goes on without them until another restore.
func TestClearedLanesAfterRestore(t *testing.T) {
	s := newFDBStorage(t, 1)
	g := s.gateway(t)
	if _, err := g.CommitDecision(t.Context(), decision("a", "one", 0, 1)); err != nil {
		t.Fatal(err)
	}
	clearLane := func() { s.edit(t, func(tx fdb.Transaction) { tx.Clear(g.key(0, "lane", "list")) }) }
	reopen := func() {
		t.Helper()
		r, report := s.isolate(t)
		if !slices.Equal(report.Subscribers, []string{"list"}) || len(report.Problems) != 0 {
			t.Fatalf("report %+v", report)
		}
		if err := r.Resume(t.Context(), approval(report)); err != nil {
			t.Fatal(err)
		}
		g = s.gateway(t)
		startList(t, g)
		s.pulls(t, "list", 0)
	}
	startList(t, g)
	clearLane()
	startList(t, g)
	s.pulls(t, "list", 1) // Nothing was ever restored.
	clearLane()

	reopen()
	resumeList(t, g)
	clearLane()
	ps, err := g.SubscriberProgress(t.Context(), []string{"list", "mail"})
	if err != nil || ps[0].Paused || !ps[1].Paused {
		t.Fatalf("progress without lanes %+v, %v", ps, err)
	}
	startList(t, g)
	s.pulls(t, "list", 1)
	clearLane()

	reopen()
}

// A damaged start record must not keep the subscriber running or the storage
// between two states.
func TestIsolateWithADamagedStartRecord(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	g := s.gateway(t)
	if _, err := g.CommitDecision(ctx, decision("a", "one", 0, 1)); err != nil {
		t.Fatal(err)
	}
	startList(t, g)
	key := g.key(0, "started", "list")
	s.edit(t, func(tx fdb.Transaction) { tx.Set(key, []byte("bad")) })
	r, report := s.isolate(t)
	if len(report.Problems) != 1 || report.Problems[0].Check != "progress" || !strings.Contains(report.Problems[0].Detail, "start record") {
		t.Fatalf("problems %+v", report.Problems)
	}
	if err := r.Resume(ctx, approval(report)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatal("resumed:", err)
	}
	// The repair that the report names.
	s.edit(t, func(tx fdb.Transaction) { tx.Clear(key) })
	report, err := r.Inspect(ctx)
	if err != nil || len(report.Problems) != 0 {
		t.Fatalf("report %+v, %v", report, err)
	}
	if err := r.Resume(ctx, approval(report)); err != nil {
		t.Fatal(err)
	}
	startList(t, s.gateway(t))
	s.pulls(t, "list", 0)
}

// Isolate must not stay between two states when it cannot read what a subscriber
// was told. It pauses the subscriber, and outside a restore the damage counts.
func TestIsolateWithDamagedControl(t *testing.T) {
	marker, contract := cellstate.GenerationKey("list"), cellstate.ContractKey("list")
	header := func(n uint32, value string) []byte {
		return append(binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint64(nil, 7), n), value...)
	}
	for name, c := range map[string]struct {
		key string
		raw []byte
		// problem is what Inspect still reports.
		problem string
	}{
		"a marker":                 {key: marker, raw: []byte("bad")},
		"the value of a marker":    {key: marker, raw: header(3, "bad")},
		"a marker without its end": {key: marker, raw: header(maxValue, strings.Repeat("x", stateInline))},
		"a contract":               {key: contract, raw: []byte("bad"), problem: `subscriber "list"`},
	} {
		for _, cleared := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/cleared lanes %v", name, cleared), func(t *testing.T) {
				t.Parallel()
				s := newFDBStorage(t, 2)
				ctx := t.Context()
				g := s.gateway(t)
				if _, err := g.CommitDecision(ctx, decision("a", "one", 0, 1)); err != nil {
					t.Fatal(err)
				}
				startList(t, g)
				if _, err := g.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: true}.Build()); err != nil {
					t.Fatal(err)
				}
				resumeList(t, g)
				version := func(n uint64) {
					t.Helper()
					if _, err := g.SetHandlerVersion(ctx, v.SetHandlerVersionRequest_builder{Subscriber: "list", HandlerVersion: n}.Build()); err != nil {
						t.Fatal(err)
					}
				}
				version(3)
				key, rest := g.key(0, "state", c.key), g.key(0, "state", []byte(c.key), 0)
				s.edit(t, func(tx fdb.Transaction) {
					tx.Set(key, c.raw)
					if len(c.raw) > stateInline {
						tx.Set(rest, []byte("too short"))
					}
					for j := range g.shards {
						if cleared {
							tx.Clear(g.key(j, "lane", "list"))
						}
					}
				})
				if _, err := g.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: true}.Build()); connect.CodeOf(err) != connect.CodeDataLoss {
					t.Fatal("a pause outside a restore:", err)
				}
				r, report := s.isolate(t)
				if !slices.Equal(report.Subscribers, []string{"list"}) {
					t.Fatalf("subscribers %q", report.Subscribers)
				}
				if c.problem != "" {
					if len(report.Problems) != 1 || !strings.Contains(report.Problems[0].Detail, c.problem) {
						t.Fatalf("problems %+v", report.Problems)
					}
					if err := r.Resume(ctx, approval(report)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
						t.Fatal("resumed:", err)
					}
					return
				}
				if len(report.Problems) != 0 {
					t.Fatalf("problems %+v", report.Problems)
				}
				if err := r.Resume(ctx, approval(report)); err != nil {
					t.Fatal(err)
				}
				g = s.gateway(t)
				startList(t, g)
				s.pulls(t, "list", 0)
				state, err := g.GetState(ctx, v.GetStateRequest_builder{Subscriber: "list"}.Build())
				if err != nil || !state.GetPaused() || !cleared && state.GetHandlerVersion() != 3 {
					t.Fatal(state, err)
				}
				if valueOf(t, s, rest) != nil {
					t.Fatal("a part of the damaged marker is left")
				}
				for j := range g.shards {
					l, err := readLane(valueOf(t, s, g.key(j, "lane", "list")))
					// A failure from before the damage must not look current.
					if err != nil || l.Epoch != state.GetGeneration() || l.Epoch <= 7 {
						t.Fatalf("generation %d on shard %d, %d in the marker, %v", l.Epoch, j, state.GetGeneration(), err)
					}
				}
				if !cleared {
					version(0)
				}
				resumeList(t, g)
				s.pulls(t, "list", 1)
			})
		}
	}
}

// A lost marker counts from one again, but the lanes still know how far it was.
func TestIsolateWithALostMarker(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	g := s.gateway(t)
	startList(t, g)
	if _, err := g.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: "list", Paused: true}.Build()); err != nil {
		t.Fatal(err)
	}
	resumeList(t, g)
	before, err := readLane(valueOf(t, s, g.key(0, "lane", "list")))
	if err != nil || before.Epoch < 2 {
		t.Fatal(before.Epoch, err)
	}
	s.edit(t, func(tx fdb.Transaction) { tx.Clear(g.key(0, "state", cellstate.GenerationKey("list"))) })
	r, report := s.isolate(t)
	if err := r.Resume(ctx, approval(report)); err != nil {
		t.Fatal(err)
	}
	g = s.gateway(t)
	state, err := g.GetState(ctx, v.GetStateRequest_builder{Subscriber: "list"}.Build())
	if err != nil || !state.GetPaused() {
		t.Fatal(state, err)
	}
	for j := range g.shards {
		l, err := readLane(valueOf(t, s, g.key(j, "lane", "list")))
		if err != nil || l.Epoch != state.GetGeneration() || l.Epoch <= before.Epoch {
			t.Fatalf("generation %d on shard %d, %d in the marker, %d before, %v", l.Epoch, j, state.GetGeneration(), before.Epoch, err)
		}
	}
}

// A key that names no subscriber cannot run, but Inspect must report it.
func TestIsolateWithADamagedName(t *testing.T) {
	s := newFDBStorage(t, 1)
	ctx := t.Context()
	g := s.gateway(t)
	startList(t, g)
	bad := []fdb.Key{g.key(0, "lane", int64(1)), g.key(0, "lane", ""), g.key(0, "started", ""), g.key(0, "state", cellstate.GenerationPrefix)}
	for _, key := range bad {
		s.edit(t, func(tx fdb.Transaction) { tx.Set(key, []byte("bad")) })
		r, report := s.isolate(t)
		if !slices.Equal(report.Subscribers, []string{"list"}) || !slices.ContainsFunc(report.Problems, func(p recovery.Problem) bool {
			return p.Check == "progress" && strings.Contains(p.Detail, fmt.Sprintf("%x", []byte(key)))
		}) {
			t.Fatalf("report with the key %x: %+v", []byte(key), report)
		}
		if err := r.Resume(ctx, approval(report)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal("resumed:", err)
		}
		s.edit(t, func(tx fdb.Transaction) { tx.Clear(key) })
	}
}

// A slow Isolate goes on after another call finished, and after an operator
// opened the domain and resumed a subscriber.
func TestSlowIsolate(t *testing.T) {
	s := newFDBStorage(t, 1)
	ctx := t.Context()
	g := s.gateway(t)
	if _, err := g.CommitDecision(ctx, decision("a", "one", 0, 1)); err != nil {
		t.Fatal(err)
	}
	startList(t, g)
	epoch := recovery.NewEpoch()
	if ok, err := s.epochs.Reserve(ctx, epoch); err != nil || !ok {
		t.Fatal("reserve", err)
	}
	if _, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*bool, error) { return g.startEpoch(tx, epoch, true) }); err != nil {
		t.Fatal(err)
	}
	r, err := s.Recover(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Isolate(ctx, epoch); err != nil {
		t.Fatal(err)
	}
	slow, _, err := r.(recoveryStorage).bind(ctx)
	if err != nil {
		t.Fatal(err)
	}
	steps := map[string]func(fdb.Transaction, *bound) error{
		"end":  slow.endEpoch,
		"hold": func(tx fdb.Transaction, _ *bound) error { return slow.holdSubscriber(tx, "list") },
	}
	for name, step := range steps {
		if done, err := slow.isolating(ctx, epoch, step); !done || err != nil {
			t.Errorf("step %q of an isolated domain: %v, %v", name, done, err)
		}
	}
	report, err := r.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Resume(ctx, approval(report)); err != nil {
		t.Fatal(err)
	}
	resumeList(t, s.gateway(t))
	for name, step := range steps {
		if _, err := slow.isolating(ctx, epoch, step); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("step %q of an open domain: %v", name, err)
		}
	}
	s.pulls(t, "list", 1)
	// Another restore began since.
	s.isolate(t)
	for name, step := range steps {
		if _, err := slow.isolating(ctx, epoch, step); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("step %q in a later restore: %v", name, err)
		}
	}
}

// A process from before a restore must not remove an outcome that it finds
// expired.
func TestAStaleProcessKeepsOutcomes(t *testing.T) {
	s := newFDBStorage(t, 1)
	ctx := t.Context()
	stale := s.gateway(t)
	r := decision("a", "one", 0, 1)
	r.SetEphemeralOutcome(true)
	if _, err := stale.CommitDecision(ctx, r); err != nil {
		t.Fatal(err)
	}
	s.restart(t)
	later := func() time.Time { return time.Now().Add(2 * time.Hour) }
	left := func() (found bool) {
		s.edit(t, func(tx fdb.Transaction) {
			found = tx.Get(stale.streamKey("outcome", streamRef(r), "one")).MustGet() != nil
		})
		return found
	}
	stale.clock.Store(&later)
	if n, err := stale.PurgeExpiredOutcomes(ctx, 0); !cellatomic.IsRestored(err) || n != 0 || !left() {
		t.Fatalf("a stale process removed %d outcomes, %v", n, err)
	}
	g := s.gateway(t)
	g.clock.Store(&later)
	if n, err := g.PurgeExpiredOutcomes(ctx, 0); err != nil || n != 1 || left() {
		t.Fatalf("removed %d outcomes, %v; want 1", n, err)
	}
}

// An idle process answers its polls from memory until a watch fires. A restore
// has to change what each of them watches.
func TestRestoreWakesPolls(t *testing.T) {
	for queue, poll := range map[string]func(context.Context, *gateway) error{
		dueWake: func(ctx context.Context, g *gateway) error {
			_, err := g.ScanState(ctx, v.ScanStateRequest_builder{Prefix: g.dueQueue(), Poller: "worker", Limit: 1}.Build())
			return err
		},
		sweepQueue: func(ctx context.Context, g *gateway) error {
			_, err := g.SweepUnique(ctx, v.SweepUniqueRequest_builder{Poll: true}.Build())
			return err
		},
	} {
		t.Run(queue, func(t *testing.T) {
			s := newFDBStorage(t, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			g := s.gateway(t)
			if err := poll(ctx, g); err != nil {
				t.Fatal(err)
			}
			slot, ok := g.polls.Load(queueKey{prefix: queue})
			if !ok || slot.(*queuePoll).watch == nil {
				t.Fatal("the poll does not sleep")
			}
			s.isolate(t)
			for watch := slot.(*queuePoll).watch; !watch.IsReady(); time.Sleep(time.Millisecond) {
				if ctx.Err() != nil {
					t.Fatal("the restore did not wake the poll")
				}
			}
			if err := poll(ctx, g); !cellatomic.IsRestored(err) {
				t.Fatal("a poll of the old process:", err)
			}
		})
	}
}

// A process that knows of the lease of another one has no watch. It asks again
// when the lease ends.
func TestStalePollOfALeasedShard(t *testing.T) {
	s := newFDBStorage(t, 1)
	ctx := t.Context()
	g, other := s.gateway(t), s.gateway(t)
	start := time.Now()
	now := start
	g.setClock(func() time.Time { return now })
	c := s.cell(t)
	timer := cellstate.NameMessage(store.TimerName{Kind: store.TimerDirect, Command: "add", ID: "k"})
	if _, err := c.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: timer, Reserve: v.TimerReservation_builder{
		Epoch: c.Epoch(), ReservationId: "k", Schedule: v.ScheduledRequest_builder{
			Targets: []*v.StreamName{v.StreamName_builder{Type: "cart", Id: "a"}.Build()}, Due: timestamppb.New(start.Add(-time.Minute)),
		}.Build(),
	}.Build()}.Build()); err != nil {
		t.Fatal(err)
	}
	poll := func(g *gateway, id string) (int, error) {
		out, err := g.ScanState(ctx, v.ScanStateRequest_builder{Prefix: g.dueQueue(), Poller: id, Limit: 1}.Build())
		return len(out.GetEntries()), err
	}
	if n, err := poll(other, "owner"); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := poll(g, "standby"); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	s.isolate(t)
	if n, err := poll(g, "standby"); n != 0 || err != nil {
		t.Fatal("a poll during the lease:", n, err)
	}
	now = time.Now().Add(pollLease)
	if _, err := poll(g, "standby"); !cellatomic.IsRestored(err) {
		t.Fatal("a poll after the lease:", err)
	}
}

// A packet can read at an older version that an earlier commit suggested. A
// restore after that version must still refuse it.
func TestOldHintAfterRestore(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	g := s.gateway(t)
	first, second := decision("a", "one", 0, 1), decision("d", "one", 0, 1)
	packets := map[string][]*v.CommitDecisionRequest{
		"only replays":    {first, second},
		"only new":        {decision("a", "two", 1, 1), decision("b", "one", 0, 1)},
		"replays and new": {first, decision("b", "two", 0, 1)},
		"no events":       {first, decision("c", "one", 0, 0)},
	}
	for _, r := range []*v.CommitDecisionRequest{first, second} {
		if _, err := g.CommitDecision(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	old, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) { return tx.GetReadVersion().Get() })
	if err != nil {
		t.Fatal(err)
	}
	s.restart(t)
	defer g.setClock(nil)
	for name, packet := range packets {
		g.useHint(old.(int64))
		out, errs := g.commitPacket(ctx, packet)
		if g.hint.used.Load() == 0 {
			t.Fatal(name, "did not use the hint")
		}
		for i, err := range errs {
			if !cellatomic.IsRestored(err) {
				t.Errorf("%s: member %d: %v, %v", name, i, out[i], err)
			}
		}
	}
	if h, err := s.gateway(t).ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "a"}.Build()); err != nil || len(h.GetRecords()) != 1 {
		t.Fatal(h, err)
	}
}

// The new epoch verifies the whole log again, and a process from before the
// restore can neither renew its audit nor halt it.
func TestAuditAfterRestore(t *testing.T) {
	s := newFDBStorage(t, 1)
	ctx := t.Context()
	old := s.gateway(t)
	if _, err := old.CommitDecision(ctx, decision("a", "one", 0, 3)); err != nil {
		t.Fatal(err)
	}
	if _, err := old.auditIncremental(ctx); err != nil {
		t.Fatal(err)
	}
	s.restart(t)
	g := s.gateway(t)
	read := func() (state auditState, cut uint64) {
		t.Helper()
		if _, err := g.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			var err error
			if state, err = g.auditIn(tx.Get(g.auditKey()).MustGet()); err == nil {
				cut, _, err = decodeAuditCut(tx.Get(g.auditShardKey(0)).MustGet())
			}
			return nil, err
		}); err != nil {
			t.Fatal(err)
		}
		return state, cut
	}
	if state, cut := read(); state.until != auditPending || cut != 0 {
		t.Fatalf("the audit of the old epoch counts: %+v, %d", state, cut)
	}
	if _, err := pullGrant(ctx, g, "list"); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal("delivered before the audit:", err)
	}
	if out, err := g.CommitDecision(ctx, decision("a", "two", 3, 2)); err != nil || out.GetVersion() != 5 {
		t.Fatal(out, err)
	}
	for name, audit := range map[string]func() error{
		"full":        func() error { return old.Audit(ctx) },
		"incremental": func() error { _, err := old.auditIncremental(ctx); return err },
		"halting":     func() error { return old.auditError(gap()) },
	} {
		if err := audit(); !cellatomic.IsRestored(err) {
			t.Errorf("a %s audit of the old epoch: %v", name, err)
		}
	}
	if state, cut := read(); state.until != auditPending || cut != 0 {
		t.Fatalf("a process of the old epoch wrote %+v, %d", state, cut)
	}
	for range 2 {
		if _, err := g.auditIncremental(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if state, cut := read(); state.until <= 0 || cut != 5 {
		t.Fatalf("audit %+v, %d", state, cut)
	}
}

// A halt belongs to the log of its epoch. The new one gets an audit of its own,
// and takes writes until that finds damage.
func TestRestoreOfAHaltedDomain(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	old := s.gateway(t)
	if err := old.halt(); err != nil {
		t.Fatal(err)
	}
	if _, err := old.CommitDecision(ctx, decision("a", "one", 0, 1)); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal("a halted domain stored a command:", err)
	}
	s.restart(t)
	if out, err := s.gateway(t).CommitDecision(ctx, decision("a", "one", 0, 1)); err != nil || out.GetVersion() != 1 {
		t.Fatal(out, err)
	}
}

// A packet, a pair of streams and the pages of a block directory must keep the
// epoch of each event.
func TestEpochsOfAPacket(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	var want []string
	for i := range 3 {
		if i > 0 {
			s.restart(t)
		}
		g := s.gateway(t)
		n := uint64(i * 11)
		var packet []*v.CommitDecisionRequest
		for _, id := range []string{"a", "b", "c"} {
			packet = append(packet, decision(id, fmt.Sprint("packet", i), n, 10))
		}
		if _, errs := g.commitPacket(ctx, packet); slices.ContainsFunc(errs, func(err error) bool { return err != nil }) {
			t.Fatal(errs)
		}
		pair := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{decision("a", fmt.Sprint("pair", i), n+10, 1), decision("b", fmt.Sprint("pair", i), n+10, 1)}}.Build()
		if _, err := g.CommitAtomic(ctx, pair); err != nil {
			t.Fatal(err)
		}
		if _, err := g.CommitDecision(ctx, decision("c", fmt.Sprint("one", i), n+10, 1)); err != nil {
			t.Fatal(err)
		}
		if err := g.Audit(ctx); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, id := range []string{"a", "b", "c"} {
			// Skip the versions of a block that starts in an earlier epoch.
			for after := uint64(0); after < n+11; after += 7 {
				h, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id, AfterVersion: after, ThroughVersion: min(after+7, n+11)}.Build())
				if err != nil {
					t.Fatal(err)
				}
				for _, rec := range h.GetRecords() {
					event := fmt.Sprint(id, rec.GetVersion(), " ", rec.GetPosition())
					if rec.GetVersion() > n {
						got = append(got, event)
					} else if !slices.Contains(want, event) {
						t.Fatalf("after %d restores: %q is not in %q", i, event, want)
					}
				}
			}
		}
		if len(got) != 33 {
			t.Fatalf("after %d restores: %d new events", i, len(got))
		}
		want = append(want, got...)
	}
}

// TestInspectFindsDamage changes one place of an isolated domain at a time.
func TestInspectFindsDamage(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	g := s.gateway(t)
	for _, id := range []string{"a", "b", "c", "d"} {
		if _, err := g.CommitDecision(ctx, decision(id, "one", 0, 2)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := g.CommitDecision(ctx, sentDecision(g, "e", "effect", 0, 1)); err != nil {
		t.Fatal(err)
	}
	pair := []*v.CommitDecisionRequest{sentDecision(g, "f", "effects", 0, 1), sentDecision(g, "g", "effects", 0, 1)}
	if _, err := g.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: pair}.Build()); err != nil {
		t.Fatal(err)
	}
	effect := g.streamKey("outcome", store.StreamRef{ID: "effect"}, "effect")
	if _, err := g.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "list"}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, err := g.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: g.log.Epoch(), Declared: v.EmissionContract_builder{Types: []*v.EmissionType{
		v.EmissionType_builder{StreamType: "order", EventUnion: "shop.v1.Event", Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build(),
	}}.Build()}.Build()); err != nil {
		t.Fatal(err)
	}
	ref := streamRef(decision("a", "one", 0, 1))
	j := g.shard(ref)
	logs := func(tx fdb.Transaction, j int) []fdb.KeyValue {
		return tx.GetRange(tupleRange(g.key(j, "log")), fdb.RangeOptions{}).GetSliceOrPanic()
	}
	// recorded is the first row of the log with another epoch.
	recorded := func(tx fdb.Transaction, epoch string) []byte {
		rec := new(v.ClusterRecord)
		if _, ok := decodeEvent(logs(tx, j)[0].Value, rec); !ok {
			panic("no event")
		}
		raw, err := encodeEvent(epoch, rec)
		if err != nil {
			panic(err)
		}
		return raw
	}
	for want, damage := range map[string]func(fdb.Transaction){
		"":        func(tx fdb.Transaction) {},
		"log":     func(tx fdb.Transaction) { rows := logs(tx, j); tx.Set(rows[0].Key, []byte("bad")) },
		"log row": func(tx fdb.Transaction) { rows := logs(tx, j); tx.Clear(rows[len(rows)-1].Key) },
		"log epoch": func(tx fdb.Transaction) {
			tx.Set(logs(tx, j)[0].Key, recorded(tx, "another"))
		},
		// The restore starts this epoch after every event of the backup.
		"log epoch of now": func(tx fdb.Transaction) {
			id, err := decodeIdentity(tx.Get(identityKey(s.domain)).MustGet())
			if err != nil {
				panic(err)
			}
			tx.Set(logs(tx, j)[0].Key, recorded(tx, id.epoch))
		},
		"log epoch missing": func(tx fdb.Transaction) {
			row := logs(tx, j)[0]
			body := row.Value[sha256.Size:]
			tx.Set(row.Key, sealed([]byte{0}, body[1+int(body[0]):]))
		},
		"log count": func(tx fdb.Transaction) { tx.Clear(g.key(j, "counter")) },
		"streams":   func(tx fdb.Transaction) { tx.Set(g.streamKey("head", ref), []byte("bad")) },
		"outcomes":  func(tx fdb.Transaction) { tx.Set(g.streamKey("outcome", ref, "one"), []byte("bad")) },
		"schedules": func(tx fdb.Transaction) {
			tx.Set(g.key(j, "state", cellstate.TimerKey(cellstate.NameMessage(store.TimerName{Kind: store.TimerDirect, Command: "add", ID: "one"}))), []byte("bad"))
		},
		"progress": func(tx fdb.Transaction) { tx.Set(g.key(j, "lane", "list"), []byte("bad")) },
		"outcomes of another stream": func(tx fdb.Transaction) {
			from, to := g.streamKey("outcome", ref, "one"), g.streamKey("outcome", ref, "copy")
			raw := tx.Get(from).MustGet()
			rows, first := logs(tx, j), decodeStamp(raw)
			for _, row := range rows {
				if s, err := g.decodeLogRow(j, g.key(j, "log"), row, new(v.ClusterRecord)); err == nil && s.TransactionVersion != first.TransactionVersion {
					tx.Set(to, append(s.Bytes(), raw[12:]...))
				}
			}
		},
		"outcomes beyond the stream": func(tx fdb.Transaction) {
			raw, err := g.encodeOutcome("add", []byte("x"), [2]uint16{}, v.CommitDecisionResponse_builder{Version: 9}.Build(), 0, time.Now())
			if err != nil {
				panic(err)
			}
			tx.Set(g.streamKey("outcome", ref, "one"), append(make([]byte, 12), raw...))
		},
		"outcomes of an effect beyond the stream": func(tx fdb.Transaction) {
			raw, err := g.encodeEffect(sentDecision(g, "e", "effect", 0, 0), [2]uint16{}, []uint64{9}, 0, time.Now(), []store.StreamRef{{Type: "cart", ID: "e"}})
			if err != nil {
				panic(err)
			}
			tx.Set(effect, append(make([]byte, 12), raw...))
		},
		"outcomes of an effect that name no stream": func(tx fdb.Transaction) {
			tx.Set(effect, tx.Get(g.streamKey("outcome", ref, "one")).MustGet())
		},
		"outcomes of a stream that are of an effect": func(tx fdb.Transaction) {
			tx.Set(g.streamKey("outcome", ref, "one"), tx.Get(effect).MustGet())
		},
		"emission control lost":       func(tx fdb.Transaction) { tx.Clear(g.controlKey(1)) },
		"emission control unreadable": func(tx fdb.Transaction) { tx.Set(g.controlKey(0), []byte("bad")) },
		"emission control of another version": func(tx fdb.Transaction) {
			c, err := readControl(tx.Get(g.controlKey(1)).MustGet())
			if err != nil {
				panic(err)
			}
			c.version++
			tx.Set(g.controlKey(1), c.pack())
		},
		"emission state lost":         func(tx fdb.Transaction) { tx.ClearRange(tupleChildren(g.key(0, "emission-record", "state"))) },
		"emission records bad":        func(tx fdb.Transaction) { tx.Set(g.key(0, "emission-record", "state", 0), []byte("bad")) },
		"shards beyond":               func(tx fdb.Transaction) { tx.Set(g.key(2, "counter"), []byte("x")) },
		"shards before":               func(tx fdb.Transaction) { tx.Set(g.key(-1, "counter"), []byte("x")) },
		"progress of a damaged start": func(tx fdb.Transaction) { tx.Set(g.key(0, "started", "list"), []byte("bad")) },
		"progress of another contract": func(tx fdb.Transaction) {
			tx.Set(g.key(0, "started", "list"), encode(startRecord{ContractID: "other"}))
		},
		"progress of a contract alone": func(tx fdb.Transaction) {
			tx.Set(g.key(0, "state", cellstate.ContractKey("gone")), []byte("bad"))
		},
		"progress ": func(tx fdb.Transaction) {
			key := g.key(j, "lane", "list")
			l, err := readLane(tx.Get(key).MustGet())
			if err != nil {
				panic(err)
			}
			l.Paused = false
			tx.Set(key, encodeLane(l))
		},
	} {
		t.Run(want, func(t *testing.T) {
			copied := s.backup(t)(aheadCluster)
			r, _ := copied.isolate(t)
			copied.edit(t, damage)
			report, err := r.Inspect(ctx)
			if err != nil {
				t.Fatal(err)
			}
			check, _, _ := strings.Cut(want, " ")
			found := check == "" && len(report.Problems) == 0
			for _, p := range report.Problems {
				found = found || p.Check == check
			}
			if !found {
				t.Fatalf("problems %+v, want %q", report.Problems, check)
			}
			if check == "" {
				return
			}
			if err := r.Resume(ctx, approval(report)); connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatal("resumed a damaged domain:", err)
			}
		})
	}
}

// onShard returns the ID of a cart that is on the shard of cart a, or not.
func onShard(g *gateway, prefix string, same bool) string {
	for i := 0; ; i++ {
		id := fmt.Sprint(prefix, i)
		if (g.shard(store.StreamRef{Type: "cart", ID: id}) == g.shard(store.StreamRef{Type: "cart", ID: "a"})) == same {
			return id
		}
	}
}

// TestInspectChecksBothStreams loses the second stream of a command or damages
// what its outcome says about that stream.
func TestInspectChecksBothStreams(t *testing.T) {
	type pair struct {
		g   *gateway
		ref store.StreamRef // The second stream.
		out fdb.Key
		// epoch is the one after the restore.
		epoch string
		// bystander is a cart on the shard of the second stream.
		bystander string
	}
	lose := func(p pair, tx fdb.Transaction) {
		j := p.g.shard(p.ref)
		for _, row := range tx.GetRange(tupleRange(p.g.key(j, "log")), fdb.RangeOptions{}).GetSliceOrPanic() {
			rec := new(v.ClusterRecord)
			if _, err := p.g.decodeLogRow(j, p.g.key(j, "log"), row, rec); err != nil {
				panic(err)
			}
			if streamRef(rec) == p.ref {
				tx.Clear(row.Key)
				tx.Add(p.g.key(j, "counter"), bytes.Repeat([]byte{255}, 8))
			}
		}
		tx.Clear(p.g.streamKey("head", p.ref))
		// An outcome of the stream itself would show the loss too.
		for _, kind := range []string{"directory", "outcome"} {
			tx.ClearRange(tupleChildren(p.g.streamKey(kind, p.ref)))
		}
	}
	rewrite := func(change func(tuple.Tuple) tuple.Tuple) func(pair, fdb.Transaction) {
		return func(p pair, tx fdb.Transaction) {
			raw := tx.Get(p.out).MustGet()
			fields, err := tuple.Unpack(raw[12:])
			if err != nil {
				panic(err)
			}
			tx.Set(p.out, append(raw[:12:12], change(fields).Pack()...))
		}
	}
	second := func(typ, id string) func(pair, fdb.Transaction) {
		return rewrite(func(f tuple.Tuple) tuple.Tuple { f[8], f[9] = typ, id; return f })
	}
	remove := func(finish bool) func(pair, fdb.Transaction) {
		return func(p pair, _ fdb.Transaction) {
			r := v.DeleteStreamRequest_builder{StreamType: p.ref.Type, StreamId: p.ref.ID}.Build()
			var err error
			if finish {
				_, err = p.g.DeleteStream(t.Context(), r)
			} else {
				_, err = p.g.beginDelete(t.Context(), cellatomic.Ref(r), p.g.checkDelete(r))
			}
			if err != nil {
				panic(err)
			}
		}
	}
	type events [2]int
	both, one, other, none := events{2, 2}, events{2, 0}, events{0, 2}, events{0, 0}
	for _, c := range []struct {
		name string
		// before runs while the domain is open, damage after it was isolated.
		before, damage func(pair, fdb.Transaction)
		events         []events
		want           string
	}{
		{name: "intact", events: []events{both, one, other, none}},
		{name: "deleted", before: remove(true), events: []events{both, one, other, none}},
		{name: "being deleted", before: remove(false), events: []events{both, one, other, none}},
		{name: "lost", damage: lose, events: []events{both, other}, want: "not in the log"},
		{name: "lost without an event of the command", damage: lose, events: []events{one, none}, want: "at version 0"},
		{name: "another stream", damage: func(p pair, tx fdb.Transaction) {
			second("cart", p.bystander)(p, tx)
		}, events: []events{both, other}, want: "another event"},
		{name: "a stream that never was", damage: second("cart", "nobody"), events: []events{one, none}, want: "at version 0"},
		{name: "no stream", damage: second("cart", ""), events: []events{both, none}, want: "inconsistent"},
		{name: "no reference", damage: rewrite(func(f tuple.Tuple) tuple.Tuple { return f[:8] }), events: []events{both, none}, want: "inconsistent"},
		{name: "another epoch", damage: func(p pair, tx fdb.Transaction) {
			rewrite(func(f tuple.Tuple) tuple.Tuple { f[2] = p.epoch; return f })(p, tx)
		}, events: []events{both, one, other}, want: "an event of another"},
		{name: "another version", damage: rewrite(func(f tuple.Tuple) tuple.Tuple {
			out := new(v.CommitAtomicResponse)
			if err := proto.Unmarshal(f[5].([]byte), out); err != nil {
				panic(err)
			}
			out.SetVersions([]uint64{out.GetVersions()[0], out.GetVersions()[1] - 1})
			f[5], _ = proto.Marshal(out)
			return f
		}), events: []events{both, other}, want: "another event"},
	} {
		for _, n := range c.events {
			for _, same := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%d and %d events/same shard %v", c.name, n[0], n[1], same), func(t *testing.T) {
					t.Parallel()
					s := newFDBStorage(t, 2)
					ctx := t.Context()
					p := pair{g: s.gateway(t)}
					p.bystander = onShard(p.g, "c", same)
					first, other := decision("a", "one", 1, n[0]), decision(onShard(p.g, "b", same), "one", 1, n[1])
					p.ref, p.out = streamRef(other), p.g.streamKey("outcome", streamRef(first), "one")
					for _, id := range []string{"a", p.ref.ID, p.bystander} {
						if _, err := p.g.CommitDecision(ctx, decision(id, "before", 0, 1)); err != nil {
							t.Fatal(err)
						}
					}
					if _, err := p.g.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{first, other}}.Build()); err != nil {
						t.Fatal(err)
					}
					if c.before != nil {
						c.before(p, fdb.Transaction{})
					}
					r, report := s.isolate(t)
					p.epoch = report.Epoch
					if c.damage != nil {
						s.edit(t, func(tx fdb.Transaction) { c.damage(p, tx) })
					}
					report, err := r.Inspect(ctx)
					if err != nil {
						t.Fatal(err)
					}
					var details []string
					for _, problem := range report.Problems {
						if problem.Check == "outcomes" {
							details = append(details, problem.Detail)
						}
					}
					if c.want == "" && len(report.Problems) != 0 || c.want != "" && (len(details) != 1 || !strings.Contains(details[0], c.want)) {
						t.Fatalf("problems %+v, want an outcome with %q", report.Problems, c.want)
					}
				})
			}
		}
	}
}

// A pair that is sent again gets no answer from an outcome that names another
// second stream, although the digest and the first stream fit.
func TestReplayNeedsBothStreams(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	g := s.gateway(t)
	for _, n := range [][2]int{{1, 1}, {1, 0}, {0, 1}, {0, 0}} {
		id := fmt.Sprintf("%d and %d", n[0], n[1])
		first, other := decision("a "+id, "one", 0, n[0]), decision("b "+id, "one", 0, n[1])
		send := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{first, other}}.Build()
		look := v.LookupAtomicRequest_builder{
			First:            v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: first.GetStreamId(), Command: "add", CommandId: "one", Payload: first.GetPayload()}.Build(),
			SecondStreamType: "cart", SecondStreamId: other.GetStreamId(),
		}.Build()
		if _, err := g.CommitAtomic(ctx, send); err != nil {
			t.Fatal(err)
		}
		key := g.streamKey("outcome", streamRef(first), "one")
		raw := valueOf(t, s, key)
		for name, c := range map[string]struct {
			typ, id string
			want    connect.Code
		}{
			"itself":       {"cart", other.GetStreamId(), 0},
			"another ID":   {"cart", first.GetStreamId(), connect.CodeDataLoss},
			"another type": {"order", other.GetStreamId(), connect.CodeDataLoss},
			"no ID":        {"cart", "", connect.CodeDataLoss},
		} {
			fields, err := tuple.Unpack(raw[12:])
			if err != nil {
				t.Fatal(err)
			}
			fields[8], fields[9] = c.typ, c.id
			s.edit(t, func(tx fdb.Transaction) { tx.Set(key, append(raw[:12:12], fields.Pack()...)) })
			sent, sendErr := g.CommitAtomic(ctx, send)
			found, lookErr := g.LookupAtomic(ctx, look)
			if c.want == 0 {
				if err := errors.Join(sendErr, lookErr); err != nil || !sent.GetReplayed() || found.GetOutcome().GetToken() != sent.GetToken() {
					t.Errorf("%s, %s: %v, %v, %v", id, name, sent, found, err)
				}
			} else if connect.CodeOf(sendErr) != c.want || connect.CodeOf(lookErr) != c.want {
				t.Errorf("%s, %s: sent again %v, looked up %v; want %v", id, name, sendErr, lookErr, c.want)
			}
		}
	}
}

// TestOutcomeLimitOfAPair fills an outcome of two streams with the longest names
// up to its limit.
func TestOutcomeLimitOfAPair(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	g := s.gateway(t)
	commit := func(id string, size int) (*v.CommitAtomicRequest, *v.CommitAtomicResponse, error) {
		ds := []*v.CommitDecisionRequest{decision("a", id, 0, 0), decision(strings.Repeat("b", 512), id, 0, 0)}
		for _, d := range ds {
			d.SetRejection(make([]byte, size))
		}
		ds[1].SetStreamType(strings.Repeat("t", 512))
		r := v.CommitAtomicRequest_builder{Decisions: ds}.Build()
		out, err := g.CommitAtomic(ctx, r)
		return r, out, err
	}
	low, high := 0, maxValue
	for high-low > 1 {
		size := (low + high) / 2
		r, out, err := commit(fmt.Sprint(size), size)
		if err != nil {
			if connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatal(err)
			}
			if raw := valueOf(t, s, g.streamKey("outcome", streamRef(r.GetDecisions()[0]), fmt.Sprint(size))); raw != nil {
				t.Fatalf("a refused command has an outcome of %d bytes", len(raw))
			}
			high = size
			continue
		}
		again, err := g.CommitAtomic(ctx, r)
		if err != nil || !again.GetReplayed() || again.GetToken() != out.GetToken() || len(again.GetRejection()) != size {
			t.Fatal("sent again:", err)
		}
		low = size
	}
	if n := len(valueOf(t, s, g.streamKey("outcome", store.StreamRef{Type: "cart", ID: "a"}, fmt.Sprint(low)))); n > maxValue || n < maxValue-8 {
		t.Fatalf("the largest outcome has %d bytes", n)
	}
}

// valueOf reads one key.
func valueOf(t *testing.T, s fdbStorage, key fdb.Key) (raw []byte) {
	t.Helper()
	s.edit(t, func(tx fdb.Transaction) { raw = tx.Get(key).MustGet() })
	return raw
}

// TestOpenRefusesAMixedRestore opens a domain that has the end of an earlier
// epoch, but not its last event.
func TestOpenRefusesAMixedRestore(t *testing.T) {
	s := newFDBStorage(t, 1)
	g := s.gateway(t)
	if _, err := g.CommitDecision(t.Context(), decision("a", "one", 0, 1)); err != nil {
		t.Fatal(err)
	}
	s.restart(t)
	s.edit(t, func(tx fdb.Transaction) { tx.ClearRange(tupleRange(g.key(0, "log"))) })
	if _, err := s.Open(t.Context()); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
}

func TestGenerations(t *testing.T) { celltest.CheckGenerations(t, openLoss) }

func TestLostCopies(t *testing.T) { remotetest.CheckLostCopies(t, openLoss) }

func openLoss(t *testing.T) (celltest.Storage, celltest.Loss) {
	s := newFDBStorage(t, 3)
	clear := func(key func(g *gateway) fdb.Key) {
		t.Helper()
		g := s.gateway(t)
		s.edit(t, func(tx fdb.Transaction) {
			tx.Clear(key(g))
		})
	}
	return s, celltest.Loss{
		Marker: func() { clear(func(g *gateway) fdb.Key { return g.key(0, "state", cellstate.GenerationKey("list")) }) },
		Lane:   func(j int) { clear(func(g *gateway) fdb.Key { return g.key(j, "lane", "list") }) },
		Source: func(j int) { clear(func(g *gateway) fdb.Key { return g.key(j, "lane", "source") }) },
		Reach: func(generation uint64) {
			g := s.gateway(t)
			s.edit(t, func(tx fdb.Transaction) {
				for j := range g.shards {
					l, err := readLane(tx.Get(g.key(j, "lane", "list")).MustGet())
					if err != nil {
						t.Error(err)
					}
					l.Epoch = generation
					tx.Set(g.key(j, "lane", "list"), encodeLane(l))
				}
			})
		},
	}
}

func TestTrackedViewErasures(t *testing.T) {
	viewtest.RunErasures(t, func(t *testing.T) celltest.Storage { return newFDBStorage(t, 4) })
}
