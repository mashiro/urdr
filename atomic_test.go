package urdr_test

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/internal/loadcart"
	"github.com/mashiro/urdr/store"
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
	app := urdr.ConnectClient(lost)
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	cart := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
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
		}, urdr.WithCommandID((*load.AddItemRequest).GetCommandId, (*load.AddItemRequest).SetCommandId))
	r := urdr.NewReactor(app, "shipping")
	urdr.Observe(r, cart, func(context.Context, urdr.Delivery[*load.CartEvent]) error { return nil })
	if err := app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if store.Shard(store.StreamRef{Type: "cart", ID: "a"}, c.Shards()) == store.Shard(store.StreamRef{Type: "cart", ID: "b"}, c.Shards()) {
		t.Fatal("test needs two shards")
	}
	req := load.AddItemRequest_builder{CommandId: "move", CartId: "a", Sku: "b", Quantity: 3}.Build()
	first, err := move.Execute(ctx, req)
	if err != nil || first.Token == "" || first.Token != lost.token || !slices.Equal(first.Versions, []uint64{1, 1}) {
		t.Fatal(first, err)
	}
	for i := 0; i < 2; i++ {
		p, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "shipping", Token: first.Token}.Build())
		if err != nil || p.GetPassed() {
			t.Fatalf("passed after %d acks: %v, %v", i, p, err)
		}
		grant, err := c.Pull(ctx, v.PullRequest_builder{Subscriber: "shipping"}.Build())
		if err != nil || len(grant.GetRecords()) != 1 {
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
	app := urdr.ConnectClient(c)
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	cart := urdr.NewStream[loadcart.State, *load.CartEvent](app, "cart")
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
	pair := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{
		v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "unaffected", Command: "pair", CommandId: "one", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build(),
		v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: loser, Command: "pair", CommandId: "one", Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added"}.Build()}}.Build(),
	}, Uniques: []*v.UniqueChange{v.UniqueChange_builder{Namespace: "sku", StreamIndex: 1, Claim: []string{"tea"}}.Build()}}.Build()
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

// cellAtomicOrder covers two blocks sharing a transaction versionstamp
// on one shard, and a checked stream that contributes no events.
func cellAtomicOrder(t *testing.T, c urdr.Cell) {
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
	}
	if prev != out.GetToken() {
		t.Fatal("same-shard token does not cover the last event")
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
	if err != nil || zero.GetToken() != "" {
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
		if err := apply(0, values); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Fatalf("257 operations: %v", err)
		}
		if err := apply(0, []string{values[0] + "x"}); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("513 bytes: %v", err)
		}
		if err := apply(0, values[:256]); err != nil {
			t.Fatalf("256 claims: %v", err)
		}
		if err := apply(1, values[256:]); connect.CodeOf(err) != connect.CodeResourceExhausted {
			t.Fatalf("257 owned: %v", err)
		}
		u, err := c.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: namespace, Value: values[256]}.Build())
		if err != nil || u.GetStreamId() != "" {
			t.Fatal("overflow leaked claim", u, err)
		}
		if err := apply(1, values[:1]); err != nil {
			t.Fatal("reclaim at capacity", err)
		}
	}
	start := time.Now()
	_, err := c.CommitAtomic(ctx, v.CommitAtomicRequest_builder{
		Decisions: []*v.CommitDecisionRequest{decision(ids[0], "free", 2), decision(ids[1], "free", 2)},
		Uniques: []*v.UniqueChange{
			v.UniqueChange_builder{Namespace: ns[:511] + "0", ReleaseAll: true}.Build(),
			v.UniqueChange_builder{Namespace: ns[:511] + "1", StreamIndex: 1, ReleaseAll: true}.Build(),
		},
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("released 512 claims in %s", time.Since(start))
	for i := range ids {
		for _, value := range []string{values[0], values[255]} {
			u, err := c.LookupUnique(ctx, v.LookupUniqueRequest_builder{Namespace: ns[:511] + strconv.Itoa(i), Value: value}.Build())
			if err != nil || u.GetStreamId() != "" {
				t.Fatal("left claim", u, err)
			}
		}
	}
}
