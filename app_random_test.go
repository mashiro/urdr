package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// These tests run two processes on one memory Cell that loses requests and
// replies, and compare what the processes report with the stored events.
// go test runs the seeds below. Look for new failures with
// go test -fuzz=FuzzCommands and go test -fuzz=FuzzDelivery.

func fuzzApp(f *testing.F, seeds uint64, run func(*testing.T, uint64)) {
	for seed := range seeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, seed uint64) {
		synctest.Test(t, func(t *testing.T) { run(t, seed) })
	})
}

// itemTrail is a state that a lost, repeated or reordered event changes.
type itemTrail struct{ Items string }

func (s itemTrail) Apply(e *load.CartEvent) itemTrail {
	i := e.GetItemAdded()
	return itemTrail{s.Items + i.GetSku() + "x" + strconv.Itoa(int(i.GetQuantity())) + ";"}
}

// inflate mutates its input. Applying it twice to one event shows.
func inflate(e *load.CartEvent) *load.CartEvent {
	i := e.GetItemAdded()
	i.SetQuantity(i.GetQuantity() * 100)
	return e
}

// lossyCell drops some requests before the Cell sees them and some replies
// after it acted.
type lossyCell struct {
	urdr.Cell
	percent int

	mu   sync.Mutex
	rand *rand.Rand
}

func (c *lossyCell) lost() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rand.IntN(100) < c.percent
}

func lossy[Req, Res any](ctx context.Context, c *lossyCell, req Req, call func(context.Context, Req) (*Res, error)) (*Res, error) {
	if c.lost() {
		return nil, connect.NewError(connect.CodeUnavailable, "request lost")
	}
	res, err := call(ctx, req)
	if err == nil && c.lost() {
		return nil, connect.NewError(connect.CodeUnavailable, "reply lost")
	}
	return res, err
}

func (c *lossyCell) Identity(ctx context.Context, r *v.IdentityRequest) (*v.IdentityResponse, error) {
	return lossy(ctx, c, r, c.Cell.Identity)
}

func (c *lossyCell) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	return lossy(ctx, c, r, c.Cell.CommitDecision)
}

func (c *lossyCell) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	return lossy(ctx, c, r, c.Cell.CommitAtomic)
}

func (c *lossyCell) LookupDecision(ctx context.Context, r *v.LookupDecisionRequest) (*v.LookupDecisionResponse, error) {
	return lossy(ctx, c, r, c.Cell.LookupDecision)
}

func (c *lossyCell) LookupAtomic(ctx context.Context, r *v.LookupAtomicRequest) (*v.LookupAtomicResponse, error) {
	return lossy(ctx, c, r, c.Cell.LookupAtomic)
}

func (c *lossyCell) ReadHistory(ctx context.Context, r *v.ReadHistoryRequest) (*v.ReadHistoryResponse, error) {
	return lossy(ctx, c, r, c.Cell.ReadHistory)
}

func (c *lossyCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	return lossy(ctx, c, r, c.Cell.PullDelivery)
}

func (c *lossyCell) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	return lossy(ctx, c, r, c.Cell.Ack)
}

func (c *lossyCell) ApplyState(ctx context.Context, r *v.ApplyStateRequest) (*v.ApplyStateResponse, error) {
	return lossy(ctx, c, r, c.Cell.ApplyState)
}

func (c *lossyCell) ApplyDelivery(ctx context.Context, r *v.ApplyDeliveryRequest) (*v.ApplyDeliveryResponse, error) {
	return lossy(ctx, c, r, c.Cell.ApplyDelivery)
}

func (c *lossyCell) GetState(ctx context.Context, r *v.GetStateRequest) (*v.GetStateResponse, error) {
	return lossy(ctx, c, r, c.Cell.GetState)
}

func (c *lossyCell) SkipFailure(ctx context.Context, r *v.SkipFailureRequest) (*v.SkipFailureResponse, error) {
	return lossy(ctx, c, r, c.Cell.SkipFailure)
}

// cartProcess is one process of an application whose commands put their
// command ID into every event.
type cartProcess struct {
	app   *urdr.App
	carts *urdr.Stream[itemTrail, *load.CartEvent]
	add   *urdr.Command[itemTrail, *load.AddItemRequest]
	move  *urdr.Command[urdr.Both[itemTrail, itemTrail], *testv1.TransferRequest]
}

func openCarts(c urdr.Cell, snapshotEvery uint64, upcast bool, opts ...urdr.Option) *cartProcess {
	p := &cartProcess{app: urdr.New(c, opts...)}
	p.carts = urdr.NewStream[itemTrail, *load.CartEvent](p.app, "cart")
	if snapshotEvery > 0 {
		p.carts.SnapshotEvery(snapshotEvery, "v1")
	}
	if upcast {
		p.carts.Upcast("v1", inflate)
	}
	events := func(commandID string, n int) []*load.CartEvent {
		var out []*load.CartEvent
		for i := range n {
			out = append(out, load.ItemAdded_builder{Sku: commandID + "." + strconv.Itoa(i), Quantity: 1}.CartEvent())
		}
		return out
	}
	p.add = urdr.NewCommand(p.carts, (*load.AddItemRequest).GetCartId, func(_ itemTrail, _ context.Context, m *load.AddItemRequest) ([]*load.CartEvent, error) {
		if m.GetQuantity() < 0 {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "refused")
		}
		return events(m.GetCommandId(), int(m.GetQuantity())), nil
	}, urdr.WithCommandID((*load.AddItemRequest).GetCommandId, (*load.AddItemRequest).SetCommandId), urdr.WithTargetRules[*load.AddItemRequest]("test"))
	p.move = urdr.NewCommand2(p.carts, (*testv1.TransferRequest).GetFromId, p.carts, (*testv1.TransferRequest).GetToId, func(_ urdr.Both[itemTrail, itemTrail], _ context.Context, m *testv1.TransferRequest) ([]*load.CartEvent, []*load.CartEvent, error) {
		id := m.GetFromId() + m.GetCommandId()
		return events(id+"from", 1), events(id+"to", 2), nil
	}, urdr.WithCommandID((*testv1.TransferRequest).GetCommandId, (*testv1.TransferRequest).SetCommandId), urdr.WithTargetRules[*testv1.TransferRequest]("test"))
	return p
}

// storedTrails folds the stored events without any of urdr's read paths. It
// returns the state at every version.
func storedTrails(t *testing.T, c urdr.Cell, id string, upcast bool) []itemTrail {
	t.Helper()
	trails := []itemTrail{{}}
	for more := true; more; {
		page, err := c.ReadStreamPage(t.Context(), v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: id, AfterVersion: uint64(len(trails) - 1)}.Build())
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range page.GetRecords() {
			e := new(load.CartEvent)
			if err := proto.Unmarshal(r.GetEvent().GetData(), e); err != nil {
				t.Fatal(err)
			}
			if upcast {
				e = inflate(e)
			}
			trails = append(trails, trails[len(trails)-1].Apply(e))
		}
		more = page.GetMore()
	}
	return trails
}

// choose derives a value from a command's identity, so that a repeated
// command asks for the same thing.
func choose(n int, identity string) int {
	h := fnv.New32a()
	h.Write([]byte(identity))
	return int(h.Sum32()>>3) % n
}

// cartCommands checks each result against the stored events, and against
// the first result of the same command.
type cartCommands struct {
	cell   urdr.Cell
	upcast bool

	mu    sync.Mutex
	first map[string]cartResult
}

type cartResult struct {
	version uint64
	token   string
	state   string
}

func (c *cartCommands) check(t *testing.T, key string, got cartResult, want string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if first, ok := c.first[key]; ok && first != got {
		t.Errorf("command %s returned %v, then %v", key, first, got)
	}
	c.first[key] = got
	if got.state != want {
		t.Errorf("command %s returned state %q at version %d, want %q", key, got.state, got.version, want)
	}
}

func maybeLost(err error) bool {
	code := connect.CodeOf(err)
	return code == connect.CodeUnavailable || code == connect.CodeAborted
}

func (c *cartCommands) move(t *testing.T, p *cartProcess, from, to, commandID string) {
	out, err := p.move.Execute(t.Context(), testv1.TransferRequest_builder{FromId: from, ToId: to, CommandId: commandID}.Build())
	if err != nil {
		if !maybeLost(err) {
			t.Errorf("moving with %s: %v", commandID, err)
		}
		return
	}
	a, b := storedTrails(t, c.cell, from, c.upcast), storedTrails(t, c.cell, to, c.upcast)
	c.check(t, from+"/"+commandID, cartResult{out.Versions[0], out.Token, out.State.A.Items + "|" + out.State.B.Items},
		a[out.Versions[0]].Items+"|"+b[out.Versions[1]].Items)
}

func (c *cartCommands) add(t *testing.T, p *cartProcess, id, commandID string, speculative bool) {
	quantity := []int32{-1, 0, 1, 1, 2, 3}[choose(6, id+commandID)]
	execute := p.add.Execute
	if speculative {
		execute = p.add.ExecuteSpeculative
	}
	out, err := execute(t.Context(), load.AddItemRequest_builder{CartId: id, CommandId: commandID, Quantity: quantity}.Build())
	switch {
	case err != nil && maybeLost(err):
	case quantity < 0:
		if connect.CodeOf(err) != connect.CodeFailedPrecondition {
			t.Errorf("refused command %s returned %v", commandID, err)
		}
	case err != nil:
		t.Errorf("adding with %s: %v", commandID, err)
	default:
		c.check(t, id+"/"+commandID, cartResult{out.Version, out.Token, out.State.Items}, storedTrails(t, c.cell, id, c.upcast)[out.Version].Items)
	}
}

// checkStateAt reads the latest, one random and one future version.
func checkStateAt(t *testing.T, p *cartProcess, id string, trails []itemTrail, r *rand.Rand) {
	t.Helper()
	head := uint64(len(trails) - 1)
	for _, version := range []uint64{0, r.Uint64N(head + 1), head + 1} {
		state, at, err := p.carts.StateAt(t.Context(), id, version)
		want := version
		if want == 0 {
			want = head
		}
		switch {
		case connect.CodeOf(err) == connect.CodeUnavailable:
		case version > head:
			if connect.CodeOf(err) != connect.CodeNotFound {
				t.Errorf("version %d of %s, past its end, returned %v", version, id, err)
			}
		case err != nil || at != want || state != trails[want]:
			t.Errorf("version %d of %s = %q at %d, %v; want %q", version, id, state, at, err, trails[want])
		}
	}
}

func FuzzCommands(f *testing.F) {
	fuzzApp(f, 60, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 0))
		cell := urdrtest.NewCluster()
		commands := &cartCommands{cell: cell, upcast: r.IntN(2) == 0, first: map[string]cartResult{}}
		snapshotEvery, cache := r.Uint64N(4), pick(r, int64(0), 20_000, 1<<20)
		var processes []*cartProcess
		for i := range uint64(2) {
			c := &lossyCell{Cell: cell, percent: 8, rand: rand.New(rand.NewPCG(seed, 1+i))}
			processes = append(processes, openCarts(c, snapshotEvery, commands.upcast, urdr.WithStateCache(cache)))
		}
		if err := urdr.New(cell).Migrate(t.Context()); err != nil {
			t.Fatal(err)
		}
		ids := []string{"a", "b", "c"}
		for round := range 25 {
			var wg sync.WaitGroup
			for range 3 {
				p, i := pick(r, processes...), r.IntN(len(ids))
				// Reuse recent IDs, so that some commands are repeats.
				commandID := fmt.Sprintf("%d-%d", round-r.IntN(3), r.IntN(3))
				speculative := r.IntN(2) == 0
				wg.Go(func() {
					if choose(4, commandID) == 0 {
						commands.move(t, p, ids[i], ids[(i+1)%len(ids)], commandID)
					} else {
						commands.add(t, p, ids[i], commandID, speculative)
					}
				})
			}
			wg.Wait()
			for _, id := range ids {
				trails := storedTrails(t, cell, id, commands.upcast)
				for _, p := range processes {
					checkStateAt(t, p, id, trails, r)
				}
			}
			if t.Failed() {
				t.FailNow()
			}
		}
		for _, id := range ids {
			trails, seen := storedTrails(t, cell, id, commands.upcast), map[string]bool{}
			for i := 1; i < len(trails); i++ {
				item := trails[i].Items[len(trails[i-1].Items):]
				if seen[item] {
					t.Errorf("event %s is stored twice in %s", item, id)
				}
				seen[item] = true
			}
		}
	})
}

// deliveries records what the handlers of both processes finished.
type deliveries struct {
	mu   sync.Mutex
	rand *rand.Rand
	done map[eventKey]bool
}

type eventKey struct {
	id      string
	version uint64
}

func (d *deliveries) roll(n int) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.rand.IntN(n)
}

// finish requires every earlier event of the stream to be finished.
func (d *deliveries) finish(t *testing.T, key eventKey) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for version := uint64(1); version < key.version; version++ {
		if !d.done[eventKey{key.id, version}] {
			t.Errorf("version %d of %s was handled before version %d", key.version, key.id, version)
		}
	}
	d.done[key] = true
}

func FuzzDelivery(f *testing.F) {
	fuzzApp(f, 24, func(t *testing.T, seed uint64) {
		r := rand.New(rand.NewPCG(seed, 0))
		ctx := t.Context()
		cell := urdrtest.NewCluster()
		seen := &deliveries{rand: rand.New(rand.NewPCG(seed, 3)), done: map[eventKey]bool{}}
		var processes []*cartProcess
		var reactors []*urdr.Action
		for i := range 2 {
			c := &lossyCell{Cell: cell, percent: 5, rand: rand.New(rand.NewPCG(seed, uint64(1+i)))}
			p := openCarts(c, 0, false)
			reactor := urdr.NewAction(p.app, "mailer", urdr.WithWorkers(1+i))
			reacting.OnEvery(reactor, p.carts, "mailer", func(ctx context.Context, e reacting.Event[*load.CartEvent]) error {
				if err := urdr.Step(ctx, e.A, "effect", func(context.Context) error { return nil }); err != nil {
					return err
				}
				var err error
				switch n := seen.roll(30); {
				case n < 4:
					return errors.New("failed")
				case n == 4:
					// Some of these outlast a lease.
					time.Sleep(time.Duration(seen.roll(15)) * time.Second)
				case n == 5:
					err = urdr.Skip(errors.New("gave up"))
				}
				seen.finish(t, eventKey{e.ID, e.Version})
				return err
			})
			processes, reactors = append(processes, p), append(reactors, reactor)
		}
		for _, p := range processes {
			urdrtest.Run(t, p.app)
		}
		ids := []string{"a", "b", "c", "d"}
		for i := range 20 {
			m := load.AddItemRequest_builder{CartId: pick(r, ids...), CommandId: strconv.Itoa(i), Quantity: 1 + r.Int32N(4)}.Build()
			if _, err := pick(r, processes...).add.Execute(ctx, m); err != nil && !maybeLost(err) {
				t.Error(err)
			}
			// A repeated pause or resume is refused, and either can be lost.
			switch r.IntN(6) {
			case 0:
				_ = ops.Pause(ctx, reactors[0])
			case 1:
				_ = ops.Resume(ctx, reactors[1])
			}
			time.Sleep(time.Duration(r.IntN(3000)) * time.Millisecond)
		}
		progress := func() urdr.Progress {
			ps, err := cell.SubscriberProgress(ctx, []string{"mailer"})
			if err != nil {
				t.Fatal(err)
			}
			return ps[0]
		}
		for progress().Paused {
			_ = ops.Resume(ctx, reactors[0])
		}
		time.Sleep(20 * time.Minute)
		if p := progress(); p.Behind != 0 {
			t.Errorf("%d events are unread after 20 minutes", p.Behind)
		}
		for _, id := range ids {
			for version := range storedTrails(t, cell, id, false)[1:] {
				if key := (eventKey{id, uint64(version + 1)}); !seen.done[key] {
					t.Errorf("version %d of %s was never handled", key.version, id)
				}
			}
		}
		for i, reactor := range reactors {
			if err := reactor.Err(); err != nil {
				t.Errorf("process %d still reports %v", i, err)
			}
		}
	})
}
