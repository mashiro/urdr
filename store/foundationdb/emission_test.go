package foundationdb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/store"
)

// meanwhile runs something once between the reads of a transaction and its
// commit.
type meanwhile struct {
	fdb.Database
	run      func()
	attempts int
}

func (m *meanwhile) Transact(fn func(fdb.Transaction) (any, error)) (any, error) {
	return m.Database.Transact(func(tx fdb.Transaction) (any, error) {
		m.attempts++
		out, err := fn(tx)
		if run := m.run; run != nil {
			m.run = nil
			run()
		}
		return out, err
	})
}

// emissionCell is a gateway of its own domain, and another one for whatever
// happens in the middle of its transactions.
type emissionCell struct {
	*gateway
	other *gateway
	mid   *meanwhile
	t     *testing.T
}

func openEmissionCell(t *testing.T) *emissionCell {
	t.Helper()
	fdbtest.RequireClusters(t)
	name := rand.Text()
	open := func() *gateway {
		g, err := openGateway("/tmp/4500.cluster", name, name, 2)
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	c := &emissionCell{gateway: open(), other: open(), t: t}
	c.mid = &meanwhile{Database: c.db.(fdb.Database)}
	c.db = c.mid
	return c
}

func (c *emissionCell) must(err error) {
	c.t.Helper()
	if err != nil {
		c.t.Fatal(err)
	}
}

// version returns a read version from before what the test does next.
func (c *emissionCell) version() int64 {
	c.t.Helper()
	at, err := c.other.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) { return tx.GetReadVersion().MustGet(), nil })
	c.must(err)
	return at.(int64)
}

// useHint freezes the clock until the packet has used this version.
// Scheduling delays must not consume the ten milliseconds the hint lasts.
func (g *gateway) useHint(at int64) {
	now := g.clockNow()
	g.setClock(func() time.Time { return now })
	g.hint = new(readHint)
	g.hint.observe(at, now)
}

// packet commits several decisions in one transaction whose first attempt reads
// at an old version.
func (c *emissionCell) packet(at int64, ds ...*v.CommitDecisionRequest) ([]*v.CommitDecisionResponse, []error) {
	c.t.Helper()
	c.useHint(at)
	defer c.setClock(nil)
	out, errs := c.commitPacket(context.Background(), ds)
	if c.hint.used.Load() == 0 {
		c.t.Fatal("no attempt used the read version")
	}
	return out, errs
}

func (c *emissionCell) delete(id string) {
	c.t.Helper()
	_, err := c.other.DeleteStream(c.t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id}.Build())
	c.must(err)
}

// TestHaltConflictsWithEveryChange halts the Cell after a transaction has read
// that it runs. Nothing that such a transaction writes may stay.
func TestHaltConflictsWithEveryChange(t *testing.T) {
	const sub = "sub"
	type step func(c *emissionCell, ctx context.Context) error
	grant := ""
	audit := func(c *emissionCell, ctx context.Context) error { return c.Audit(ctx) }
	pull := func(c *emissionCell, ctx context.Context) error {
		out, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: sub}.Build())
		if err == nil && out.GetGrant().GetGrantId() == "" {
			return errors.New("no grant")
		}
		grant = out.GetGrant().GetGrantId()
		return err
	}
	pulled := func(c *emissionCell, ctx context.Context) error { return errors.Join(audit(c, ctx), pull(c, ctx)) }
	change := []*v.StateChange{v.StateChange_builder{Key: "step/a", Value: []byte("a")}.Build()}
	claim := func(command string, version uint64, u *v.UniqueChange) *v.CommitAtomicRequest {
		return v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{decision("claims", command, version, 1)}, Uniques: []*v.UniqueChange{u}}.Build()
	}
	for _, tc := range []struct {
		name         string
		prepare, run step
	}{
		{"commit", nil, func(c *emissionCell, ctx context.Context) error {
			_, err := c.CommitDecision(ctx, decision("new", "k", 0, 1))
			return err
		}},
		{"packet", nil, func(c *emissionCell, ctx context.Context) error {
			_, errs := c.commitPacket(ctx, []*v.CommitDecisionRequest{decision("x", "k", 0, 1), decision("y", "k", 0, 1)})
			return errors.Join(errs...)
		}},
		{"atomic", nil, func(c *emissionCell, ctx context.Context) error {
			_, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{decision("x", "k", 0, 1), decision("y", "k", 0, 0)}}.Build())
			return err
		}},
		{"grant", audit, pull},
		{"renew", pulled, func(c *emissionCell, ctx context.Context) error {
			_, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: sub, GrantId: grant}.Build())
			return err
		}},
		{"ack", pulled, func(c *emissionCell, ctx context.Context) error {
			_, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: sub, GrantId: grant}.Build())
			return err
		}},
		{"state", nil, func(c *emissionCell, ctx context.Context) error {
			_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{Changes: change}.Build())
			return err
		}},
		{"start", nil, func(c *emissionCell, ctx context.Context) error {
			_, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: sub}.Build())
			return err
		}},
		{"pause", nil, func(c *emissionCell, ctx context.Context) error {
			_, err := c.PauseSubscriber(ctx, v.PauseSubscriberRequest_builder{Subscriber: sub, Paused: true}.Build())
			return err
		}},
		{"delete", nil, func(c *emissionCell, ctx context.Context) error {
			_, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "first"}.Build())
			return err
		}},
		{"sweep", func(c *emissionCell, ctx context.Context) error {
			if _, err := c.CommitAtomic(ctx, claim("one", 0, v.UniqueChange_builder{Namespace: "sku", Claim: []string{"tea"}}.Build())); err != nil {
				return err
			}
			_, err := c.CommitAtomic(ctx, claim("two", 1, v.UniqueChange_builder{Namespace: "sku", ReleaseAll: true}.Build()))
			return err
		}, func(c *emissionCell, ctx context.Context) error {
			_, err := c.SweepUnique(ctx, &v.SweepUniqueRequest{})
			return err
		}},
		{"emission", nil, func(c *emissionCell, ctx context.Context) error {
			return emissionStore{c.gateway}.Update(ctx, func(tx emission.Tx) error { return tx.SetVersion(2) })
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := openEmissionCell(t)
			_, err := c.CommitDecision(t.Context(), decision("first", "k", 0, 1))
			c.must(err)
			if tc.prepare != nil {
				c.must(tc.prepare(c, t.Context()))
			}
			before := c.state()
			c.mid.run = func() {
				c.must(c.other.halt())
				before = c.state()
			}
			if err := tc.run(c, t.Context()); !errors.Is(err, errAuditHalted) {
				t.Errorf("%s = %v, want the halt", tc.name, err)
			}
			if after := c.state(); after != before {
				t.Errorf("%s changed the Cell after its halt", tc.name)
			}
		})
	}
}

// state is everything that the domain stores.
func (c *emissionCell) state() string {
	c.t.Helper()
	out, err := c.other.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		var all []byte
		for j := range c.shards {
			prefix := c.key(j, "")
			rng, err := fdb.PrefixRange(prefix[:len(prefix)-2])
			if err != nil {
				return nil, err
			}
			for _, row := range tx.GetRange(rng, fdb.RangeOptions{}).GetSliceOrPanic() {
				all = append(append(append(all, row.Key...), 0), row.Value...)
			}
		}
		return string(all), nil
	})
	c.must(err)
	return out.(string)
}

// TestHintedPacketSeesTheCell gives the first attempt a read version from
// before a halt, a deletion or a contract. Replays write nothing, so that no
// conflict tells them.
func TestHintedPacketSeesTheCell(t *testing.T) {
	ctx := t.Context()
	saved := func(c *emissionCell) (a, b *v.CommitDecisionRequest) {
		a, b = decision("a", "k", 0, 1), decision("b", "k", 0, 1)
		for _, r := range []*v.CommitDecisionRequest{a, b} {
			_, err := c.CommitDecision(ctx, r)
			c.must(err)
		}
		return a, b
	}
	t.Run("halt", func(t *testing.T) {
		for _, mixed := range []bool{false, true} {
			c := openEmissionCell(t)
			a, b := saved(c)
			if mixed {
				b = decision("new", "k", 0, 1)
			}
			at := c.version()
			c.must(c.other.halt())
			_, errs := c.packet(at, a, b)
			for i, err := range errs {
				if !errors.Is(err, errAuditHalted) {
					t.Errorf("mixed %v: member %d = %v, want the halt", mixed, i, err)
				}
			}
		}
	})
	t.Run("delete", func(t *testing.T) {
		for _, mixed := range []bool{false, true} {
			c := openEmissionCell(t)
			a, b := saved(c)
			if mixed {
				b = decision("new", "k", 0, 1)
			}
			at := c.version()
			c.delete("a")
			out, errs := c.packet(at, a, b)
			if connect.CodeOf(errs[0]) != connect.CodeFailedPrecondition {
				t.Errorf("mixed %v: the replay on a deleted stream = %v, %v", mixed, out[0], errs[0])
			}
			if errs[1] != nil || out[1].GetReplayed() == mixed {
				t.Errorf("mixed %v: the other member = %v, %v", mixed, out[1], errs[1])
			}
		}
	})
	t.Run("contract", func(t *testing.T) {
		c := openEmissionCell(t)
		a, _ := saved(c)
		at := c.version()
		declared := v.EmissionContract_builder{Types: []*v.EmissionType{v.EmissionType_builder{StreamType: "cart", EventUnion: "shop.v1.CartEvent",
			Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build()}}.Build()
		_, err := c.other.BeginEmissionChange(ctx, v.BeginEmissionChangeRequest_builder{SourceEpoch: c.log.Epoch(), OperationId: "op", Declared: declared}.Build())
		c.must(err)
		out, errs := c.packet(at, a, decision("new", "k", 0, 1))
		if errs[0] != nil || !out[0].GetReplayed() {
			t.Errorf("the replay = %v, %v", out[0], errs[0])
		}
		if !emission.IsClosed(errs[1]) {
			t.Errorf("a write of a closed stream type = %v", errs[1])
		}
	})
}

// TestAuditRenewalConflictsWithNothing renews the audit in the middle of a
// commit and of an acknowledgement.
func TestAuditRenewalConflictsWithNothing(t *testing.T) {
	ctx := t.Context()
	c := openEmissionCell(t)
	c.must(c.Audit(ctx))
	for i, run := range []func() error{
		func() error { _, err := c.CommitDecision(ctx, decision("a", "k", 0, 1)); return err },
		func() error {
			_, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "sub"}.Build())
			return err
		},
	} {
		c.mid.attempts = 0
		c.mid.run = func() {
			c.other.setClock(func() time.Time { return time.Now().Add(time.Duration(i+1) * time.Second) })
			_, err := c.other.publishAudit(ctx)
			c.must(err)
		}
		c.must(run())
		if c.mid.attempts != 1 {
			t.Errorf("transaction %d took %d attempts", i, c.mid.attempts)
		}
	}
}

// TestLargeContract stores a contract that needs several values.
func TestLargeContract(t *testing.T) {
	c := openEmissionCell(t)
	var types []*v.EmissionType
	for i := range 700 {
		cases := make([]*v.EmissionCase, 8)
		for k := range cases {
			cases[k] = v.EmissionCase_builder{Number: int32(k + 1), Name: fmt.Sprint("case-of-the-event-union-", k)}.Build()
		}
		types = append(types, v.EmissionType_builder{StreamType: fmt.Sprintf("type-%04d", i), EventUnion: "shop.v1.Event", Cases: cases}.Build())
	}
	out, err := c.ExtendEmission(t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: c.log.Epoch(), Declared: v.EmissionContract_builder{Types: types}.Build()}.Build())
	c.must(err)
	read, err := c.other.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil || len(read.GetContract().GetTypes()) != 700 || read.GetState().GetContractId() != out.GetState().GetContractId() {
		t.Fatal(len(read.GetContract().GetTypes()), err)
	}
}

// TestLostContract loses the record of the active contract. Its versions must
// not start again, because processes know them with other rules.
func TestLostContract(t *testing.T) {
	c := openEmissionCell(t)
	extend := func(typ string) error {
		_, err := c.ExtendEmission(t.Context(), v.ExtendEmissionRequest_builder{SourceEpoch: c.log.Epoch(), Declared: v.EmissionContract_builder{Types: []*v.EmissionType{
			v.EmissionType_builder{StreamType: typ, EventUnion: "shop.v1.Event", Cases: []*v.EmissionCase{v.EmissionCase_builder{Number: 1, Name: "added"}.Build()}}.Build(),
		}}.Build()}.Build())
		return err
	}
	c.must(extend("cart"))
	c.must(extend("order"))
	_, err := c.db.Transact(func(tx fdb.Transaction) (any, error) {
		tx.ClearRange(tupleChildren(c.key(0, "emission-record", "state")))
		return nil, nil
	})
	c.must(err)
	if err := extend("ticket"); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal("the contract started again:", err)
	}
}

// A change of the contract must not lose against writers forever. It conflicts
// with the first event of a stream type, which changes its answer, and with no
// later one.
func TestWrittenConflictsWithTheFirstEvent(t *testing.T) {
	c := openEmissionCell(t)
	c.must(c.Migrate(t.Context()))
	for _, had := range []bool{false, true} {
		var answers []bool
		c.mid.attempts = 0
		c.mid.run = func() {
			version := uint64(0)
			if had {
				version = 1
			}
			_, err := c.other.CommitDecision(t.Context(), decision("s", fmt.Sprint(version), version, 1))
			c.must(err)
		}
		c.must(emissionStore{c.gateway}.Update(t.Context(), func(tx emission.Tx) error {
			has, err := tx.Written("cart")
			answers = append(answers, has)
			return errors.Join(err, tx.Put("test", []byte("x")))
		}))
		if want := map[bool]int{false: 2, true: 1}[had]; c.mid.attempts != want || !answers[len(answers)-1] {
			t.Errorf("with events before: %v, %d attempts answer %v, want %d", had, c.mid.attempts, answers, want)
		}
	}
}

// An erasure lists the Views that applied the stream. One that starts at the same
// moment has to be on the list, while the work of the others must not hold the
// erasure back.
func TestFollowersConflictWithAStart(t *testing.T) {
	c := openEmissionCell(t)
	ctx := t.Context()
	c.must(c.Migrate(ctx))
	_, err := c.other.CommitDecision(ctx, decision("s", "1", 0, 1))
	c.must(err)
	start := func(name string) {
		_, err := c.other.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: name}.Build())
		c.must(err)
	}
	start("early")
	c.must(c.Audit(ctx)) // A grant needs it.
	ref := store.StreamRef{Type: "cart", ID: "s"}
	for _, step := range []struct {
		what     string
		run      func()
		attempts int
		want     []string
	}{
		{"a start", func() { start("late") }, 2, []string{"early", "late"}},
		{"a grant", func() {
			_, err := c.other.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "early"}.Build())
			c.must(err)
		}, 1, []string{"early", "late"}},
	} {
		c.mid.attempts, c.mid.run = 0, step.run
		var names []string
		c.must(emissionStore{c.gateway}.Update(ctx, func(tx emission.Tx) (err error) {
			names, err = tx.Followers(ref)
			return errors.Join(err, tx.Put("test", []byte(step.what)))
		}))
		slices.Sort(names)
		if c.mid.attempts != step.attempts || !slices.Equal(names, step.want) {
			t.Errorf("%s: %d attempts found %q, want %d and %q", step.what, c.mid.attempts, names, step.attempts, step.want)
		}
	}
}
