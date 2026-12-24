package celltest

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/testutil/loadcart"
	"github.com/mashiro/urdr/internal/testutil/permit"
	"github.com/mashiro/urdr/internal/testutil/tokens"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

type lostAtomicReply struct {
	urdr.Cell
	token string
}

func (c *lostAtomicReply) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	result, err := c.Cell.CommitAtomic(ctx, r)
	if err == nil && c.token == "" {
		c.token = result.GetToken()
		return nil, connect.NewError(connect.CodeUnavailable, "lost commit reply")
	}
	return result, err
}

func cellAtomic(t *testing.T, c urdr.Cell) {
	lost := &lostAtomicReply{Cell: c}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	app := urdr.New(lost)
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	cart := load.NewCartStream[loadcart.State](app)
	cart.SnapshotEvery(1, "cart-v1")
	cart.SnapshotWith(loadcart.Encode, loadcart.Decode)
	calls, loads := 0, 0
	move := urdr.NewCommand2With(cart, (*load.AddItemRequest).GetCartId, cart, (*load.AddItemRequest).GetSku,
		func(context.Context, *load.AddItemRequest) (int, error) { loads++; return loads, nil },
		func(_ urdr.Both[loadcart.State, loadcart.State], _ context.Context, m *load.AddItemRequest, _ int) ([]*load.CartEvent, []*load.CartEvent, error) {
			calls++
			if m.GetQuantity() == 0 {
				return nil, nil, connect.NewError(connect.CodeFailedPrecondition, "empty")
			}
			left := load.ItemAdded_builder{Sku: "left", Quantity: m.GetQuantity()}.CartEvent()
			right := load.ItemAdded_builder{Sku: "right", Quantity: m.GetQuantity()}.CartEvent()
			return urdr.Events(left), urdr.Events(right), nil
		}, urdr.WithCommandID((*load.AddItemRequest).GetCommandId, (*load.AddItemRequest).SetCommandId), urdr.WithTargetRules[*load.AddItemRequest]("test"))
	r := urdr.NewReactor(app, "shipping")
	urdr.Observe(r, cart, func(context.Context, urdr.Delivery[*load.CartEvent]) error { return nil })
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	// On a single shard both records arrive in the same grant.
	records := 1
	if store.Shard(store.StreamRef{Type: "cart", ID: "a"}, c.Shards()) == store.Shard(store.StreamRef{Type: "cart", ID: "b"}, c.Shards()) {
		records = 2
	}
	req := load.AddItemRequest_builder{CommandId: "move", CartId: "a", Sku: "b", Quantity: 3}.Build()
	first, err := move.Execute(ctx, req)
	if err != nil || first.Token == "" || first.Token != lost.token || !slices.Equal(first.Versions, []uint64{1, 1}) {
		t.Fatal(first, err)
	}
	for range 2 / records {
		wantPassed(t, c, "shipping", first.Token, waiting)
		grant, err := pullGrant(ctx, c, "shipping")
		if err != nil || len(grant.GetRecords()) != records {
			t.Fatal(grant, err)
		}
		if _, err = c.Ack(ctx, v.AckRequest_builder{Subscriber: "shipping", GrantId: grant.GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Await(ctx, first.Token); err != nil {
		t.Fatal(err)
	}
	other := load.AddItemRequest_builder{CommandId: "move", CartId: "b", Sku: "a", Quantity: 2}.Build()
	if _, err = move.Execute(ctx, other); err != nil {
		t.Fatal(err)
	}
	again, err := move.Execute(ctx, req)
	if err != nil || again.Token != first.Token || again.State.A.Items != 3 || again.State.B.Items != 3 || calls != 2 || !slices.Equal(again.Versions, first.Versions) {
		t.Fatal(again, calls, err)
	}
	req.SetSku("c")
	if _, err = move.Execute(ctx, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	req.SetCommandId("empty")
	req.SetQuantity(0)
	for range 2 {
		if _, err = move.Execute(ctx, req); connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Fatal(err)
		}
	}
	if calls != 3 || loads != 3 {
		t.Fatalf("loaded %d times, decided %d times", loads, calls)
	}
}

// cellClaims races two distinct owners, then checks a conflicting pair
// cannot append even its unclaimed side.
func cellClaims(t *testing.T, c urdr.Cell) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	app := urdr.New(c)
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	cart := load.NewCartStream[loadcart.State](app)
	owner := urdr.NewUnique(app, "sku")
	urdr.ClaimUnique(owner, cart, func(e urdr.Envelope[*load.CartEvent], tx *urdr.UniqueTx) {
		item := e.Event.GetItemAdded()
		if item.GetQuantity() > 0 {
			tx.Claim(item.GetSku())
		} else {
			tx.Release(item.GetSku())
		}
	})
	add := load.NewLoadServiceAddItemCommand(cart, loadcart.State.Add)
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, id := range []string{"a", "b"} {
		go func() {
			_, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: id, CommandId: "one", Sku: "tea", Quantity: 1}.Build())
			results <- err
		}()
	}
	var wins, losses int
	for range 2 {
		if err := <-results; err == nil {
			wins++
		} else if connect.CodeOf(err) == connect.CodeAlreadyExists {
			losses++
		} else {
			t.Fatal(err)
		}
	}
	winner, ok, err := owner.Lookup(ctx, "tea")
	if wins != 1 || losses != 1 || err != nil || !ok || winner != "a" && winner != "b" {
		t.Fatal(wins, losses, winner, err)
	}
	loser := "a"
	if winner == "a" {
		loser = "b"
	}
	data, err := proto.Marshal(load.ItemAdded_builder{Sku: "tea"}.CartEvent())
	if err != nil {
		t.Fatal(err)
	}
	itemAdded := v.DecidedEvent_builder{EventCase: "item_added", Data: data}.Build()
	pair := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{
		v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "unaffected", Command: "pair", CommandId: "one", Events: []*v.DecidedEvent{itemAdded}}.Build(),
		v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: loser, Command: "pair", CommandId: "one", Events: []*v.DecidedEvent{itemAdded}}.Build(),
	}, Uniques: []*v.UniqueChange{v.UniqueChange_builder{Namespace: "sku", StreamIndex: 1, Claim: []string{"tea"}}.Build()}}.Build()
	permit.Follow(t, c, pair.GetDecisions()...)
	if _, err := c.CommitAtomic(ctx, pair); connect.CodeOf(err) != connect.CodeAlreadyExists {
		t.Fatal(err)
	}
	for _, id := range []string{"unaffected", loser} {
		history, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id}.Build())
		if err != nil || history.GetThroughVersion() != 0 {
			t.Fatal(history, err)
		}
	}
	if _, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: winner, CommandId: "release", Sku: "tea", Quantity: -1}.Build()); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := owner.Lookup(ctx, "tea"); ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := add.Execute(ctx, load.AddItemRequest_builder{CartId: loser, CommandId: "one", Sku: "tea", Quantity: 1}.Build()); err != nil {
		t.Fatal(err)
	}
}

// CheckAtomicOrder covers the events of two streams that one transaction
// writes on one shard, and a checked stream that contributes no events.
func CheckAtomicOrder(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	first := store.StreamRef{Type: "cart", ID: "first"}
	second := store.StreamRef{Type: "cart"}
	for i := 0; ; i++ {
		second.ID = strconv.Itoa(i)
		if store.Shard(first, c.Shards()) == store.Shard(second, c.Shards()) {
			break
		}
	}
	d := func(id string, version uint64, n int, key string) *v.CommitDecisionRequest {
		var events []*v.DecidedEvent
		for range n {
			events = append(events, v.DecidedEvent_builder{EventCase: "added", Data: []byte("x")}.Build())
		}
		return v.CommitDecisionRequest_builder{Command: "update", CommandId: key, ExpectedVersion: version, StreamType: "cart", StreamId: id, Events: events}.Build()
	}
	commit := func(key string, a, b uint64, na, nb int) (*v.CommitAtomicResponse, error) {
		return c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d(first.ID, a, na, key), d(second.ID, b, nb, key)}}.Build())
	}
	out, err := commit("same", 0, 0, 2, 2)
	if err != nil || !slices.Equal(out.GetVersions(), []uint64{2, 2}) {
		t.Fatal(out, err)
	}
	var prev string
	var ends []string
	for _, id := range []string{first.ID, second.ID} {
		res, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id}.Build())
		if err != nil || len(res.GetRecords()) != 2 {
			t.Fatal(res, err)
		}
		for _, record := range res.GetRecords() {
			if prev != "" {
				if cmp, ok := c.ComparePositions(prev, record.GetPosition()); !ok || cmp >= 0 {
					t.Fatal("unordered atomic append")
				}
			}
			prev = record.GetPosition()
		}
		ends = append(ends, prev)
	}
	// A subscriber can handle one stream and still fail on the other.
	if got := tokens.Ends(t, out.GetToken()); !slices.Equal(got, ends) {
		t.Fatalf("the token ends at %q, want the last event of both streams, %q", got, ends)
	}
	if _, err := commit("stale", 2, 1, 1, 0); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if _, err := commit("stale", 2, 2, 1, 0); err != nil {
		t.Fatal(err)
	}
	single, err := commit("right", 3, 2, 0, 1)
	if err != nil || single.GetToken() == "" || !slices.Equal(single.GetVersions(), []uint64{3, 3}) {
		t.Fatal(single, err)
	}
	replay, err := commit("right", 3, 2, 0, 1)
	if err != nil || !replay.GetReplayed() || replay.GetToken() != single.GetToken() {
		t.Fatal(replay, err)
	}
	zero, err := commit("no-events", 3, 3, 0, 0)
	if err != nil || len(tokens.Ends(t, zero.GetToken())) != 0 {
		t.Fatal(zero, err)
	}
	if _, err = c.CommitDecision(ctx, d(first.ID, 3, 1, "no-events")); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	if _, err = c.CommitDecision(ctx, d(second.ID, 3, 1, "no-events")); err != nil {
		t.Fatal(err)
	}
}

func cellClaimLimits(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	ns := strings.Repeat("n", 512)
	var values []string
	for i := range 257 {
		digits := strconv.Itoa(i)
		values = append(values, strings.Repeat("x", 512-len(digits))+digits)
	}
	ids := []string{strings.Repeat("a", 512), strings.Repeat("b", 512)}
	decision := func(id, cmd string, ver uint64) *v.CommitDecisionRequest {
		return v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "reserve", CommandId: cmd, ExpectedVersion: ver, Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "reserved", Data: []byte("ok")}.Build()}}.Build()
	}
	for i, id := range ids {
		namespace := ns[:511] + strconv.Itoa(i)
		apply := func(ver uint64, vs []string) error {
			_, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{decision(id, strconv.Itoa(int(ver)), ver)}, Uniques: []*v.UniqueChange{v.UniqueChange_builder{Namespace: namespace, Claim: vs}.Build()}}.Build())
			return err
		}
		if err := apply(0, values); connect.CodeOf(err) != connect.CodeResourceExhausted || !strings.Contains(err.Error(), "256 unique operations per command") || !strings.Contains(err.Error(), "any number of values") {
			t.Fatalf("257 operations: %v", err)
		}
		if err := apply(0, []string{values[0] + "x"}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("513 bytes: %v", err)
		}
		if err := apply(0, values[:256]); err != nil {
			t.Fatalf("256 claims: %v", err)
		}
		if err := apply(1, values[256:]); err != nil {
			t.Fatalf("257 owned: %v", err)
		}
		u, err := c.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: namespace, Value: values[256]}.Build())
		if err != nil || u.GetStreamId() != id {
			t.Fatal("missing claim", u, err)
		}
	}
	// Count both bulk releases once across the pair. The over-budget
	// attempt must leave the same command ID and stream versions usable.
	free := func(n int) error {
		_, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{
			Decisions: []*v.CommitDecisionRequest{decision(ids[0], "free", 2), decision(ids[1], "free", 2)},
			Uniques: []*v.UniqueChange{
				v.UniqueChange_builder{Namespace: ns[:511] + "0", ReleaseAll: true}.Build(),
				v.UniqueChange_builder{Namespace: ns[:511] + "1", StreamIndex: 1, ReleaseAll: true}.Build(),
				v.UniqueChange_builder{Namespace: "other", Claim: values[:n]}.Build(),
			},
		}.Build())
		return err
	}
	if err := free(255); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("257 operations across two streams: %v", err)
	}
	start := time.Now()
	if err := free(254); err != nil {
		t.Fatal(err)
	}
	t.Logf("released 514 claims and took 254 in %s", time.Since(start))
	for i := range ids {
		for _, value := range []string{values[0], values[255]} {
			u, err := c.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: ns[:511] + strconv.Itoa(i), Value: value}.Build())
			if err != nil || u.GetStreamId() != "" {
				t.Fatal("left claim", u, err)
			}
		}
	}
}

// cellManyClaims runs without an App worker so correctness cannot depend
// on when obsolete rows are collected.
func cellManyClaims(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	versions := map[string]uint64{}
	change := func(id, ns string, claim, release []string, all bool) {
		t.Helper()
		n := versions[id]
		d := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: "own", CommandId: strconv.FormatUint(n, 10), ExpectedVersion: n, Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "reserved"}.Build()}}.Build()
		u := v.UniqueChange_builder{Namespace: ns, Claim: claim, Release: release, ReleaseAll: all}.Build()
		_, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d}, Uniques: []*v.UniqueChange{u}}.Build())
		if err != nil {
			t.Fatal(id, n, err)
		}
		versions[id]++
	}
	check := func(ns, value, id string) {
		t.Helper()
		res, err := c.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: ns, Value: value}.Build())
		if err != nil || res.GetStreamId() != id {
			t.Fatalf("%s %s: got %v, %v, want %q", ns, value, res, err, id)
		}
	}
	var values []string
	for i := range 1280 {
		values = append(values, strconv.Itoa(i))
	}
	for chunk := range slices.Chunk(values, 256) {
		change("one", "sku", chunk, nil, false)
	}
	check("sku", "1279", "one")
	change("one", "alias", []string{"0"}, nil, false)
	change("one", "sku", nil, []string{"1"}, false)
	check("sku", "1", "")
	change("two", "sku", []string{"1"}, nil, false)
	change("one", "sku", []string{"0"}, nil, true)
	check("sku", "0", "one")
	check("sku", "1", "two")
	check("sku", "1279", "")
	check("alias", "0", "one")
	change("two", "sku", []string{"1279"}, nil, false)
	page, err := c.SweepUnique(ctx, &v.SweepUniqueRequest{})
	if err != nil || !page.GetProgress() {
		t.Fatalf("first page: %v %v", page, err)
	}
	// Interrupt the sweep, start two independent sweep loops, and race
	// both against a new claim for the old owner and a transfer.
	sweep := func() error {
		for range 100 {
			page, err := c.SweepUnique(ctx, &v.SweepUniqueRequest{})
			if err != nil || !page.GetProgress() {
				return err
			}
		}
		return context.DeadlineExceeded
	}
	race := func(f func()) {
		t.Helper()
		done := make(chan error, 2)
		for range 2 {
			go func() { done <- sweep() }()
		}
		f()
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if err := sweep(); err != nil {
			t.Fatal(err)
		}
	}
	race(func() {
		change("one", "sku", []string{"998"}, nil, false)
		change("two", "sku", []string{"999"}, nil, false)
	})
	check("sku", "0", "one")
	check("sku", "998", "one")
	check("sku", "999", "two")
	check("sku", "1279", "two")
	for chunk := range slices.Chunk(values[2:998], 256) {
		change("one", "sku", chunk, nil, false)
	}
	if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "one"}.Build()); err != nil {
		t.Fatal(err)
	}
	check("alias", "0", "")
	check("sku", "0", "")
	check("sku", "997", "")
	change("two", "alias", []string{"0"}, nil, false)
	race(func() {
		for chunk := range slices.Chunk(values[:999], 256) {
			change("two", "sku", chunk, nil, false)
		}
	})
	for _, value := range []string{"0", "1", "990", "997", "998", "999", "1279"} {
		check("sku", value, "two")
	}
	check("alias", "0", "two")

	// A newly started App drains a persisted backlog even if it receives
	// no commands. The worker must keep asking until the last page.
	change("two", "sku", nil, nil, true)
	worker := &sweepProbe{Cell: c, idle: make(chan int, 1)}
	app := urdr.New(worker)
	load.NewCartStream[loadcart.State](app)
	urdr.NewUnique(app, "sku")
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	urdrtest.Run(t, app)
	select {
	case pages := <-worker.idle:
		if pages < 2 {
			t.Fatalf("only %d cleanup pages", pages)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("App did not finish sweeping")
	}
	check("sku", "999", "")
	check("alias", "0", "two")
}

type sweepProbe struct {
	urdr.Cell
	pages int
	idle  chan int
}

func (p *sweepProbe) SweepUnique(ctx context.Context, r *v.SweepUniqueRequest) (*v.SweepUniqueResponse, error) {
	page, err := p.Cell.SweepUnique(ctx, r)
	if err == nil && r.GetPoll() {
		if page.GetProgress() {
			p.pages++
		} else {
			select {
			case p.idle <- p.pages:
			default:
			}
		}
	}
	return page, err
}

// checkPairLimits verifies that limits apply across the entire command.
// Rejected pairs must leave both versions and the command ID available.
func checkPairLimits(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	id := strings.Repeat("a", 512)
	commit := func(streamID, commandID string, n, size int) error {
		event := v.DecidedEvent_builder{EventCase: "added", Data: make([]byte, size)}.Build()
		events := make([]*v.DecidedEvent, n)
		for i := range events {
			events[i] = event
		}
		decision := func(stream string, batch []*v.DecidedEvent) *v.CommitDecisionRequest {
			return v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: commandID, Events: batch}.Build()
		}
		_, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{
			decision("first", events[:n/2]), decision(streamID, events[n/2:]),
		}}.Build())
		return err
	}
	for _, tc := range []struct {
		stream, command string
		count, size     int
	}{
		{id + "x", id, 2, 1},
		{id, id + "x", 2, 1},
		{id, id, 257, 1},
		{id, id, 18, 60000},
	} {
		if err := commit(tc.stream, tc.command, tc.count, tc.size); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("stream bytes %d, command bytes %d, %d events of %d bytes: %v", len(tc.stream), len(tc.command), tc.count, tc.size, err)
		}
	}
	if err := commit(id, id, 256, 1); err != nil {
		t.Fatal(err)
	}
}
