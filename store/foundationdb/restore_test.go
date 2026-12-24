package foundationdb

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/celltest"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/internal/testutil/remotetest"
	"github.com/mashiro/urdr/recovery"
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
}

func newFDBStorage(t *testing.T, shards int) fdbStorage {
	fdbtest.RequireClusters(t)
	return fdbStorage{t, baseCluster, rand.Text(), shards, new(int)}
}

func (s fdbStorage) Open(context.Context) (urdr.Cell, error) {
	c, err := OpenDomain(s.file, s.domain, s.domain, s.shards)
	if err != nil {
		return nil, err
	}
	s.t.Cleanup(func() { _ = c.Close() })
	return c, nil
}

func (s fdbStorage) Recover(ctx context.Context) (recovery.Storage, error) {
	return OpenDomainRecovery(ctx, s.file, s.domain, s.domain, s.shards)
}

func (s fdbStorage) gateway(t *testing.T) *gateway {
	t.Helper()
	g, err := openGateway(s.file, s.domain, s.domain, s.shards)
	if err != nil {
		t.Fatal(err)
	}
	return g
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

func TestRestore(t *testing.T) {
	remotetest.RunRestore(t, func(t *testing.T) celltest.Storage { return newFDBStorage(t, 4) })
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
	if _, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*bool, error) { return g.startEpoch(tx, epoch) }); err != nil {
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
	if _, err := r.Inspect(ctx); connect.CodeOf(err) != connect.CodeFailedPrecondition {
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
	for name, packet := range packets {
		g.hint = new(readHint)
		g.hint.observe(old.(int64), g.clockNow())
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
	if _, err := g.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "list"}.Build()); err != nil {
		t.Fatal(err)
	}
	ref := streamRef(decision("a", "one", 0, 1))
	j := g.shard(ref)
	logs := func(tx fdb.Transaction, j int) []fdb.KeyValue {
		return tx.GetRange(tupleRange(g.key(j, "log")), fdb.RangeOptions{}).GetSliceOrPanic()
	}
	for want, damage := range map[string]func(fdb.Transaction){
		"":        func(tx fdb.Transaction) {},
		"log":     func(tx fdb.Transaction) { rows := logs(tx, j); tx.Set(rows[0].Key, []byte("bad")) },
		"log row": func(tx fdb.Transaction) { rows := logs(tx, j); tx.Clear(rows[len(rows)-1].Key) },
		"log epoch": func(tx fdb.Transaction) {
			rows, rec := logs(tx, j), new(v.ClusterRecord)
			if err := proto.Unmarshal(checkedBody(rows[0].Value), rec); err != nil {
				panic(err)
			}
			rec.SetStoredEpoch("another")
			raw, err := proto.Marshal(rec)
			if err != nil {
				panic(err)
			}
			hash := sha256.Sum256(raw)
			tx.Set(rows[0].Key, append(hash[:], raw...))
		},
		"log count": func(tx fdb.Transaction) { tx.Clear(g.key(j, "counter")) },
		"streams":   func(tx fdb.Transaction) { tx.Set(g.streamKey("head", ref), []byte("bad")) },
		"outcomes":  func(tx fdb.Transaction) { tx.Set(g.streamKey("outcome", ref, "one"), []byte("bad")) },
		"schedules": func(tx fdb.Transaction) { tx.Set(g.key(j, "state", cellstate.TimerPrefix+"one"), []byte("bad")) },
		"progress":  func(tx fdb.Transaction) { tx.Set(g.key(j, "lane", "list"), []byte("bad")) },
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
