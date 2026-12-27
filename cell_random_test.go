package urdr_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/internal/testutil/fdbtest"
	"github.com/mashiro/urdr/store/foundationdb"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
	"github.com/mashiro/urdr/urdrtest"
)

// The memory Cell is the model. Both Cells get the same random operations
// and must answer alike. go test runs the seeds below. Look for new failures
// with go test -fuzz=FuzzPostgresCell and scripts/with-test-db.

func FuzzPostgresCell(f *testing.F) {
	fuzzCell(f, func(t *testing.T) urdr.Cell {
		return openPostgres(t, postgrestest.Pool(t), postgres.WithShards(1))
	})
}

func FuzzFoundationDBCell(f *testing.F) {
	fdbtest.RequireClusters(f)
	fuzzCell(f, func(t *testing.T) urdr.Cell {
		name := urdr.NewID()
		c, err := foundationdb.OpenDomain("/tmp/4500.cluster", name, name, 1)
		if err != nil {
			t.Fatal(err)
		}
		return c
	})
}

func fuzzCell(f *testing.F, open func(*testing.T) urdr.Cell) {
	for seed := range uint64(24) {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed uint64) {
		t.Parallel()
		compareCells(t, open(t), seed)
	})
}

var (
	randomStreams     = []string{"a", "b", "c", "d", "e"}
	randomSubscribers = []string{"s1", "s2", "s3"}
)

// comparedCell names what a Cell chose itself, such as positions and grant
// IDs, by what they stand for, so that two Cells can be compared.
type comparedCell struct {
	urdr.Cell
	names     map[string]string // by position
	positions map[string]string // by name
	order     []string          // names, in the same order on both Cells
	tokens    []string          // in the order they were first returned
	grants    []heldGrant
}

type heldGrant struct {
	subscriber, id string
	records        []string // Their positions.
}

func (c *comparedCell) records(records []*v.ClusterRecord) string {
	var b strings.Builder
	for _, r := range records {
		name := fmt.Sprintf("%s@%d", r.GetStreamId(), r.GetVersion())
		if old, ok := c.names[r.GetPosition()]; ok && old != name {
			name = "position of both " + old + " and " + name
		} else {
			c.names[r.GetPosition()], c.positions[name] = name, r.GetPosition()
		}
		fmt.Fprintf(&b, "%s:%s:%x ", name, r.GetEvent().GetEventCase(), r.GetEvent().GetData())
	}
	return b.String()
}

func (c *comparedCell) token(token string) string {
	if token == "" {
		return "no token"
	}
	if !slices.Contains(c.tokens, token) {
		c.tokens = append(c.tokens, token)
	}
	parsed, err := commandtoken.Parse(token)
	if err != nil {
		return err.Error()
	}
	var out []string
	for _, r := range parsed.Ranges {
		out = append(out, fmt.Sprintf("%s@%d-%d at %s", r.Stream.ID, r.First, r.Last, c.names[r.Position]))
	}
	return fmt.Sprint(out)
}

func resultCode(err error) string {
	if err == nil {
		return "ok"
	}
	return connect.CodeOf(err).String()
}

// randomOp is one operation with its arguments already drawn.
type randomOp struct {
	name string
	run  func(context.Context, *comparedCell) string
}

type randomCalls struct {
	*rand.Rand
	heads    map[string]uint64
	commands int
}

func pick[T any](r *rand.Rand, from ...T) T { return from[r.IntN(len(from))] }

func (r *randomCalls) oneIn(n int) bool { return r.IntN(n) == 0 }

func (r *randomCalls) next() randomOp {
	switch n := r.IntN(100); {
	case n < 32:
		return r.commit()
	case n < 38:
		return r.lookup()
	case n < 46:
		return r.history()
	case n < 50:
		return r.page()
	case n < 64:
		return r.pull()
	case n < 74:
		return r.acknowledge()
	case n < 77:
		return r.start()
	case n < 81:
		return r.pause()
	case n < 82:
		return r.setVersion()
	case n < 87:
		return r.deleteStream()
	default:
		return r.changeState()
	}
}

func (r *randomCalls) decision(id, commandID string, payload byte, rejected bool, events int) *v.CommitDecisionRequest {
	expected := r.heads[id]
	if r.oneIn(8) {
		expected = r.Uint64N(expected + 3)
	}
	d := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: commandID, Payload: []byte{payload}, ExpectedVersion: expected, Actor: "who"}
	for i := range events {
		d.Events = append(d.Events, v.DecidedEvent_builder{EventCase: "added", Data: []byte{payload, byte(i)}}.Build())
	}
	if rejected {
		d.Rejection = []byte("no")
	} else if events > 0 && r.oneIn(2) {
		end := expected + uint64(events)
		d.Snapshot = v.StreamSnapshot_builder{StateVersion: pick(r.Rand, "v1", "v2"), Version: end, Data: []byte(strconv.FormatUint(end, 10))}.Build()
	}
	return d.Build()
}

func (r *randomCalls) commit() randomOp {
	r.commands++
	commandID := strconv.Itoa(r.commands)
	if r.oneIn(5) {
		commandID = strconv.Itoa(1 + r.IntN(r.commands))
	}
	var payload byte
	if r.oneIn(8) {
		payload = 1
	}
	rejected := r.oneIn(10)
	events := func(n int) int {
		if rejected {
			return 0
		}
		return r.IntN(n)
	}
	first, second := pick(r.Rand, randomStreams...), pick(r.Rand, randomStreams...)
	decisions := []*v.CommitDecisionRequest{r.decision(first, commandID, payload, rejected, events(4))}
	if first != second && r.oneIn(3) {
		decisions = append(decisions, r.decision(second, commandID, payload, rejected, events(3)))
	}
	var uniques []*v.UniqueChange
	for range r.IntN(3) {
		i := r.IntN(len(decisions))
		if len(decisions[i].GetEvents()) == 0 {
			continue
		}
		u := v.UniqueChange_builder{StreamIndex: uint32(i), Namespace: pick(r.Rand, "n", "m")}
		values := []string{pick(r.Rand, "x", "y", "z")}
		switch r.IntN(4) {
		case 0, 1:
			u.Claim = values
		case 2:
			u.Release = values
		case 3:
			u.ReleaseAll = true
			if r.oneIn(2) {
				u.Claim = values
			}
		}
		uniques = append(uniques, u.Build())
	}
	req := v.CommitAtomicRequest_builder{Decisions: decisions, Uniques: uniques}.Build()
	return randomOp{"commit " + req.String(), func(ctx context.Context, c *comparedCell) string {
		out, err := c.CommitAtomic(ctx, req)
		if err == nil && !out.GetReplayed() {
			for i, d := range decisions {
				r.heads[d.GetStreamId()] = out.GetVersions()[i]
				h, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: d.GetStreamId(), AfterVersion: d.GetExpectedVersion()}.Build())
				if err != nil {
					return "reading what was committed: " + err.Error()
				}
				c.records(h.GetRecords())
			}
		}
		code := resultCode(err)
		// With one stale and one deleted stream, either answer is right.
		if len(decisions) == 2 && (code == "aborted" || code == "failed_precondition") {
			code = "stale or deleted"
		}
		return fmt.Sprint(code, out.GetVersions(), out.GetReplayed(), string(out.GetRejection()), c.token(out.GetToken()))
	}}
}

func (r *randomCalls) lookup() randomOp {
	id, commandID := pick(r.Rand, randomStreams...), strconv.Itoa(1+r.IntN(r.commands+1))
	one := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "add", CommandId: commandID, Payload: []byte{0}}.Build()
	pair := v.LookupAtomicRequest_builder{First: one}
	if r.oneIn(2) {
		pair.SecondStreamType, pair.SecondStreamId = "cart", pick(r.Rand, randomStreams...)
	}
	return randomOp{fmt.Sprint("lookup ", id, " ", commandID, " ", pair.SecondStreamId), func(ctx context.Context, c *comparedCell) string {
		a, errA := c.LookupDecision(ctx, one)
		b, errB := c.LookupAtomic(ctx, pair.Build())
		return fmt.Sprint(resultCode(errA), a.HasOutcome(), a.GetOutcome().GetVersion(), c.token(a.GetOutcome().GetToken()), string(a.GetOutcome().GetRejection()),
			resultCode(errB), b.HasOutcome(), b.GetOutcome().GetVersions(), c.token(b.GetOutcome().GetToken()))
	}}
}

func (r *randomCalls) history() randomOp {
	req := v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: pick(r.Rand, randomStreams...), ThroughVersion: r.Uint64N(8), SnapshotStateVersion: pick(r.Rand, "", "v1", "v2")}
	if r.oneIn(2) {
		req.AfterVersion = r.Uint64N(6)
	}
	return randomOp{fmt.Sprintf("history %+v", req), func(ctx context.Context, c *comparedCell) string {
		h, err := c.ReadHistory(ctx, req.Build())
		return fmt.Sprint(resultCode(err), h.GetThroughVersion(), h.GetSnapshot().GetVersion(), string(h.GetSnapshot().GetData()), c.records(h.GetRecords()))
	}}
}

func (r *randomCalls) page() randomOp {
	req := v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: pick(r.Rand, randomStreams...), BeforeVersion: r.Uint64N(8), Limit: r.Uint32N(4), Reverse: r.oneIn(2)}
	if r.oneIn(2) {
		req.AfterVersion = r.Uint64N(6)
	}
	return randomOp{fmt.Sprintf("page %+v", req), func(ctx context.Context, c *comparedCell) string {
		p, err := c.ReadStreamPage(ctx, req.Build())
		return fmt.Sprint(resultCode(err), p.GetMore(), c.records(p.GetRecords()))
	}}
}

func (r *randomCalls) pull() randomOp {
	subscriber, version, room := pick(r.Rand, randomSubscribers...), uint64(0), r.Uint32N(3)
	if r.oneIn(6) {
		version = r.Uint64N(3)
	}
	return randomOp{fmt.Sprint("pull ", subscriber, " version ", version, " room ", room), func(ctx context.Context, c *comparedCell) string {
		d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: subscriber, HandlerVersion: version, MaxParked: room}.Build())
		granted := d.GetGrant().GetGrantId() != ""
		out := fmt.Sprint(resultCode(err), granted, d.GetSuperseded(), c.records(d.GetGrant().GetRecords()))
		if granted {
			held := heldGrant{subscriber: subscriber, id: d.GetGrant().GetGrantId()}
			for _, rec := range d.GetGrant().GetRecords() {
				held.records = append(held.records, rec.GetPosition())
			}
			c.grants = append(c.grants, held)
			// The rest means nothing without a grant.
			out += fmt.Sprint(d.GetGeneration(), d.GetSkipped(), d.GetParkRoom())
			for _, f := range d.GetFailures() {
				out += fmt.Sprint(" ", f.GetStreamId(), "@", f.GetVersion(), " ", f.GetError(), " ", f.GetFailures())
			}
		}
		return out
	}}
}

func (r *randomCalls) acknowledge() randomOp {
	back, at, prefix, renew := 0, r.IntN(1000), r.oneIn(2), r.oneIn(5)
	if r.oneIn(4) {
		back = r.IntN(4)
	}
	fails, retries := r.oneIn(2), r.Uint32N(3)
	return randomOp{fmt.Sprintf("ack grant -%d, prefix %v at %d, renew %v, fails %v with retries %d", back, prefix, at, renew, fails, retries), func(ctx context.Context, c *comparedCell) string {
		if len(c.grants) <= back {
			return "no grant"
		}
		g := c.grants[len(c.grants)-1-back]
		if renew {
			_, err := c.RenewGrant(ctx, v.RenewGrantRequest_builder{Subscriber: g.subscriber, GrantId: g.id}.Build())
			return "renew " + resultCode(err)
		}
		ack := v.AckRequest_builder{Subscriber: g.subscriber, GrantId: g.id, MaxBackoffMillis: 1}
		if fails {
			// Retries are due before the next call. One failure at a time
			// leaves no choice of the stream to retry first.
			defer time.Sleep(3 * time.Millisecond)
			i := at % len(g.records)
			event := v.ParkedEvent_builder{Position: g.records[i], Error: "e"}.Build()
			if retries > 0 {
				ack.MaxRetries = proto.Uint32(retries - 1)
			}
			if prefix {
				ack.Park = []*v.ParkedEvent{event}
			} else {
				ack.Blocked = event
				if i > 0 {
					ack.ThroughPosition = g.records[i-1]
				}
			}
			_, err := c.Ack(ctx, ack.Build())
			return "fail " + c.names[g.records[i]] + " " + resultCode(err)
		}
		if !prefix || len(c.order) == 0 {
			_, err := c.Ack(ctx, ack.Build())
			return "ack " + resultCode(err)
		}
		through := c.order[at%len(c.order)]
		ack.ThroughPosition = c.positions[through]
		if _, err := c.Ack(ctx, ack.Build()); err != nil {
			// A lost grant and a foreign position can both be the reason.
			return "ack refused through " + through
		}
		return "ack through " + through
	}}
}

func (r *randomCalls) start() randomOp {
	req := v.StartSubscriberRequest_builder{Subscriber: pick(r.Rand, randomSubscribers...)}
	switch r.IntN(3) {
	case 0:
		req.FromNow = proto.Bool(true)
	case 1:
		req.FromSubscriber = proto.String(pick(r.Rand, randomSubscribers...))
	}
	if r.oneIn(4) {
		req.HandlerVersion = r.Uint64N(3)
	}
	msg := req.Build()
	return randomOp{"start " + msg.String(), func(ctx context.Context, c *comparedCell) string {
		out, err := c.StartSubscriber(ctx, msg)
		return fmt.Sprint(resultCode(err), out.GetHandlerVersion())
	}}
}

func (r *randomCalls) pause() randomOp {
	req := v.PauseSubscriberRequest_builder{Subscriber: pick(r.Rand, randomSubscribers...), Paused: r.oneIn(2), Actor: "who"}.Build()
	return randomOp{"pause " + req.String(), func(ctx context.Context, c *comparedCell) string {
		_, err := c.PauseSubscriber(ctx, req)
		return resultCode(err)
	}}
}

func (r *randomCalls) setVersion() randomOp {
	req := v.SetHandlerVersionRequest_builder{Subscriber: pick(r.Rand, randomSubscribers...), HandlerVersion: r.Uint64N(3), Actor: "who"}.Build()
	return randomOp{"set version " + req.String(), func(ctx context.Context, c *comparedCell) string {
		_, err := c.SetHandlerVersion(ctx, req)
		return resultCode(err)
	}}
}

func (r *randomCalls) deleteStream() randomOp {
	req := v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: pick(r.Rand, randomStreams...)}
	for _, name := range randomSubscribers {
		if r.oneIn(2) {
			req.IgnoredSubscribers = append(req.IgnoredSubscribers, name)
		}
		if r.oneIn(4) {
			req.Reactors = append(req.Reactors, name)
		}
	}
	msg := req.Build()
	return randomOp{"delete " + msg.String(), func(ctx context.Context, c *comparedCell) string {
		_, err := c.DeleteStream(ctx, msg)
		return resultCode(err)
	}}
}

// changeState writes what a group and an operator keep for a delivery.
func (r *randomCalls) changeState() randomOp {
	subscriber, at, kind := pick(r.Rand, randomSubscribers...), r.IntN(1000), r.IntN(3)
	expected, generation := int64(r.IntN(3)-1), r.Uint64N(3)
	remove, fenced := r.oneIn(4), r.oneIn(2)
	return randomOp{fmt.Sprint("state of ", subscriber, " at ", at, " kind ", kind, " expected ", expected, " remove ", remove, " fenced ", fenced, " by ", generation), func(ctx context.Context, c *comparedCell) string {
		if len(c.order) == 0 {
			return "no event"
		}
		name := c.order[at%len(c.order)]
		position := c.positions[name]
		var key string
		var value any
		switch kind {
		case 0:
			key, value = cellstate.Failing(subscriber), cellstate.Failure{Skipped: []string{position}}
		case 1:
			key, value = cellstate.Failing(subscriber), cellstate.Failure{Position: position, Error: "f", Generation: generation}
		case 2:
			key, value = cellstate.StepPrefix(subscriber, position)+"one", "x"
		}
		change := cellstate.Put(key, value, expected)
		if remove {
			change = cellstate.Delete(key, expected)
		}
		req := v.ApplyStateRequest_builder{Changes: []*v.StateChange{change}}
		if fenced {
			req.Subscriber, req.Generation = subscriber, proto.Uint64(generation)
		}
		_, err := c.ApplyState(ctx, req.Build())
		return name + " " + resultCode(err)
	}}
}

// contents reads everything the operations can have changed.
func (c *comparedCell) contents(ctx context.Context) string {
	var b strings.Builder
	progress, err := c.SubscriberProgress(ctx, randomSubscribers)
	fmt.Fprintln(&b, resultCode(err))
	for _, p := range progress {
		fmt.Fprintln(&b, p.Name, "total", p.TotalEvents, "behind", p.Behind, "parked", p.Parked, "paused", p.Paused, "lags", p.Lag > 0)
	}
	for _, name := range c.order {
		e, err := c.ReadEvent(ctx, v.ReadEventRequest_builder{Position: c.positions[name]}.Build())
		fmt.Fprint(&b, name, " ", resultCode(err), e.GetRecord().GetVersion(), " passed")
		for _, subscriber := range randomSubscribers {
			p, err := c.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: subscriber, Position: c.positions[name]}.Build())
			fmt.Fprint(&b, " ", resultCode(err), p.GetPassed())
		}
		fmt.Fprintln(&b)
	}
	for _, token := range c.tokens {
		fmt.Fprint(&b, c.token(token), " passed")
		for _, subscriber := range randomSubscribers {
			p, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: subscriber, Token: token}.Build())
			fmt.Fprint(&b, " ", resultCode(err), p.GetStatus())
		}
		fmt.Fprintln(&b)
	}
	for _, namespace := range []string{"n", "m"} {
		for _, value := range []string{"x", "y", "z"} {
			u, err := c.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: namespace, Value: value}.Build())
			fmt.Fprintln(&b, "unique", namespace, value, resultCode(err), u.GetStreamId())
		}
	}
	streams, err := c.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: "cart", Limit: 100}.Build())
	fmt.Fprint(&b, "streams ", resultCode(err))
	for _, s := range streams.GetStreams() {
		fmt.Fprint(&b, " ", s.GetStreamId(), "@", s.GetVersion())
	}
	fmt.Fprint(&b, "\nreplay ")
	cuts, err := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{StreamType: "cart"}.Build())
	fmt.Fprint(&b, resultCode(err), len(cuts.GetCuts()), " ")
	for _, cut := range cuts.GetCuts() {
		req := v.ReadReplayRequest_builder{Source: cut.GetSource(), Shard: cut.GetShard(), EndPosition: cut.GetEndPosition(), Limit: 7}.Build()
		for done := false; !done; {
			page, err := c.ReadReplay(ctx, req)
			if err != nil {
				return b.String() + err.Error()
			}
			fmt.Fprint(&b, c.records(page.GetRecords()))
			req.SetAfterPosition(page.GetNextPosition())
			done = page.GetDone()
		}
	}
	latest, err := c.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: 5}.Build())
	fmt.Fprintln(&b, "\nlatest", resultCode(err), len(latest.GetRecords()))
	for _, prefix := range []string{"failing/", "inherited/", "step/"} {
		state, err := c.ScanState(ctx, v.ScanStateRequest_builder{Prefix: prefix, Limit: 1000}.Build())
		fmt.Fprintln(&b, prefix, resultCode(err), len(state.GetEntries()))
	}
	return b.String()
}

func compareCells(t *testing.T, cell urdr.Cell, seed uint64) {
	const steps = 150
	ctx := t.Context()
	cells := [2]*comparedCell{}
	for i, c := range []urdr.Cell{urdrtest.NewClusterWithOptions(urdrtest.ClusterOptions{Shards: 1}), cell} {
		if err := c.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
		cells[i] = &comparedCell{Cell: c, names: map[string]string{}, positions: map[string]string{}}
	}
	want, got := cells[0], cells[1]
	calls := &randomCalls{Rand: rand.New(rand.NewPCG(seed, 0)), heads: map[string]uint64{}}
	var trace []string
	compare := func(what, a, b string) {
		t.Helper()
		if a != b {
			t.Fatalf("seed %d: %s differs after\n%s\nmemory: %s\ncell:   %s", seed, what, strings.Join(trace[max(0, len(trace)-25):], "\n"), a, b)
		}
	}
	// The Cells read their own clocks, so stop before a lease could end.
	leases := time.Now().Add(8 * time.Second)
	for step := range steps {
		if time.Now().After(leases) {
			t.Logf("stopped after %d of %d steps, before a lease ends", step, steps)
			return
		}
		op := calls.next()
		a, b := op.run(ctx, want), op.run(ctx, got)
		trace = append(trace, op.name+" => "+a)
		compare("result", a, b)
		var added []string
		for name := range want.positions {
			if !slices.Contains(want.order, name) {
				added = append(added, name)
			}
		}
		slices.Sort(added)
		want.order, got.order = append(want.order, added...), append(got.order, added...)
		if step%15 == 14 {
			compare("contents", want.contents(ctx), got.contents(ctx))
		}
	}
}
