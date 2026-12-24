package urdr_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/urdrtest"
)

// pagingCell calls between after each page of claims that is not the last.
type pagingCell struct {
	urdr.Cell
	pages   int
	between func(page int)
}

func (c *pagingCell) RebuildClaims(ctx context.Context, r *v.RebuildClaimsRequest) (*v.RebuildClaimsResponse, error) {
	out, err := c.Cell.RebuildClaims(ctx, r)
	if err == nil && !r.GetDone() {
		c.pages++
		c.between(c.pages)
	}
	return out, err
}

// parts claims every part of an email that commas separate.
func (r *deployment) parts(opts ...urdr.ClaimOption) *urdr.Unique {
	u := urdr.NewUnique(r.app, "email")
	urdr.ClaimUnique(u, r.accounts, claimParts, opts...)
	return u
}

func claimParts(e urdr.Envelope[*testv1.AccountEvent], tx *urdr.UniqueTx) {
	if o := e.Event.GetOpened(); o != nil {
		for part := range strings.SplitSeq(o.GetEmail(), ",") {
			tx.Claim(part)
		}
	}
}

// A stream can be deleted while its claims are rebuilt, wherever the page ends
// in it. All other streams keep every claim, also when another process goes on
// or the answers get lost.
func TestDeletingAStreamBetweenPagesOfClaims(t *testing.T) {
	const page, size = 256, 3
	values := func(id string, n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("%s-%03d", id, i)
		}
		return out
	}
	for _, c := range []struct {
		name string
		// first is how many claims the stream before the deleted one has.
		first, deleted int
		after          int
	}{
		{"before its first claim", page, size, 1},
		{"after its first claim", page - 1, size, 1},
		{"before its last claim", page - size + 1, size, 1},
		{"after its last claim", page - size, size, 1},
		{"in its second page", page - 1, 2 * page, 2},
	} {
		for _, how := range []string{"one process", "another process", "lost answers"} {
			t.Run(c.name+"/"+how, func(t *testing.T) {
				onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
					ctx := awaitCtx(t)
					old := open(nil)
					old.migrate(t)
					streams := map[string][]string{"a": values("a", c.first), "b": values("b", c.deleted),
						"c": values("c", size), "d": values("d", page+size), "e": values("e", size)}
					for id, claims := range streams {
						if _, err := old.open.Execute(ctx, openReq(id, strings.Join(claims, ","))); err != nil {
							t.Fatal(err)
						}
					}

					first, stop := context.WithCancel(ctx)
					defer stop()
					next := open(func(cell urdr.Cell) urdr.Cell {
						paging := &pagingCell{Cell: cell, between: func(page int) {
							if page != c.after {
								return
							}
							if err := old.accounts.Delete(ctx, "b"); err != nil {
								t.Error(err)
							}
							if how == "another process" {
								stop()
							}
						}}
						if how == "lost answers" {
							return &forgetfulCell{Cell: paging}
						}
						return paging
					})
					owners := next.parts()
					change := func(ctx context.Context, r *deployment) error {
						for {
							op, err := r.app.BeginEmissionChange(ctx, "parts")
							if err == nil {
								return op.Complete(ctx)
							}
							if connect.CodeOf(err) != connect.CodeUnavailable {
								return err
							}
						}
					}
					err := change(first, next)
					if how == "another process" {
						if err == nil {
							t.Fatal("the first process did not stop")
						}
						other := open(nil)
						owners = other.parts()
						err = change(ctx, other)
					}
					if err != nil {
						t.Fatal(err)
					}
					for id, claims := range streams {
						for _, value := range claims {
							owner, ok, err := owners.Lookup(ctx, value)
							if err != nil || ok != (id != "b") || ok && owner != id {
								t.Fatalf("%s belongs to %q %v %v", value, owner, ok, err)
							}
						}
					}
				})
			})
		}
	}
}

// open tells whether the Cell takes the events of the accounts.
func (r *deployment) wantOpen(t *testing.T, id string) {
	t.Helper()
	if _, err := r.open.Execute(t.Context(), openReq(id, id+"@x")); err != nil {
		t.Fatalf("the events are not open: %v", err)
	}
	at, err := r.cell.ReadEmission(t.Context(), &v.ReadEmissionRequest{})
	if err != nil || at.GetState().GetOperationId() != "" || len(at.GetState().GetClosed()) != 0 {
		t.Fatal(at, err)
	}
}

// A release cannot rebuild the claims of a stream type that it does not
// register. It learns that before anything closes.
func TestRebuildNeedsEveryStreamTypeOfTheNamespace(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		others := func(r *deployment, u *urdr.Unique, opts ...urdr.ClaimOption) *deployment {
			urdr.ClaimUnique(u, urdr.NewStream[Account, *testv1.AccountEvent](r.app, "other"), claimParts, opts...)
			return r
		}
		old := open(nil)
		others(old, old.parts())
		old.migrate(t)
		old.wantOpen(t, "a")

		next := open(nil)
		next.parts(urdr.WithClaimVersion("2"))
		_, err := next.app.BeginEmissionChange(ctx, "2")
		wantCode(t, err, connect.CodeFailedPrecondition)
		if !strings.Contains(err.Error(), `"other"`) {
			t.Error("the error does not name the stream type:", err)
		}
		old.wantOpen(t, "b")

		// The same operation works for a release that has the stream type.
		whole := open(nil)
		others(whole, whole.parts(urdr.WithClaimVersion("2")), urdr.WithClaimVersion("2"))
		changeEmission(t, whole.app, "2")
		whole.wantOpen(t, "c")
	})
}

// emailChanged is an event of a release that this one does not know.
func emailChanged(id string, permit *v.EmissionPermit) *v.CommitDecisionRequest {
	data := protowire.AppendBytes(protowire.AppendTag(nil, 99, protowire.BytesType), []byte("\x0a\x03a@x"))
	return v.CommitDecisionRequest_builder{StreamType: "account", StreamId: id, Command: "c", CommandId: "k", Emission: permit,
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "email_changed", EventNumber: 99, Data: data}.Build()}}.Build()
}

// A release that went back does not know a case that a later one has stored. It
// cannot tell which values that case claims, and closes nothing.
func TestRebuildNeedsEveryCaseOfTheContract(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		old := open(nil)
		old.migrate(t)
		at, err := old.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
		if err != nil {
			t.Fatal(err)
		}
		later := proto.CloneOf(at.GetContract())
		for _, typ := range later.GetTypes() {
			if typ.GetStreamType() == "account" {
				typ.SetCases(append(typ.GetCases(), v.EmissionCase_builder{Number: 99, Name: "email_changed"}.Build()))
			}
		}
		out, err := old.cell.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: at.GetSourceEpoch(), Declared: later}.Build())
		if err != nil {
			t.Fatal(err)
		}
		permits := emission.Permits(at.GetSourceEpoch(), out.GetState(), later)
		if _, err := old.cell.CommitDecision(ctx, emailChanged("later", permits["account"])); err != nil {
			t.Fatal(err)
		}

		next := open(nil)
		next.emails()
		_, err = next.app.BeginEmissionChange(ctx, "emails")
		wantCode(t, err, connect.CodeFailedPrecondition)
		if !strings.Contains(err.Error(), `"email_changed"`) {
			t.Error("the error does not name the case:", err)
		}
		old.wantOpen(t, "b")
	})
}

// Events that a client stored without the contract can have a case that nobody
// has declared. The rebuild finds it, and the change ends without effect.
func TestRebuildFindsAnUnknownStoredCase(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		next := open(nil)
		next.emails()
		body := emailChanged("", nil).GetEvents()[0]
		renamed := v.DecidedEvent_builder{EventCase: "opened", Data: body.GetData()}.Build()
		opened, err := proto.Marshal(testv1.Opened_builder{Email: "other@x"}.AccountEvent())
		if err != nil {
			t.Fatal(err)
		}
		for id, event := range map[string]*v.DecidedEvent{
			"case": body,
			"body": renamed,
			"name": v.DecidedEvent_builder{EventCase: "deposited", Data: opened}.Build(),
		} {
			stored := emailChanged(id, nil)
			stored.SetEvents([]*v.DecidedEvent{event})
			if _, err := next.cell.CommitDecision(ctx, stored); err != nil {
				t.Fatal(err)
			}
		}
		for _, id := range []string{"body", "case", "name"} {
			change, err := next.app.BeginEmissionChange(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			err = change.Complete(ctx)
			wantCode(t, err, connect.CodeFailedPrecondition)
			if !strings.Contains(err.Error(), "account-"+id) {
				t.Errorf("the error does not name the event of %s: %v", id, err)
			}
			at, err := next.cell.ReadEmission(ctx, v.ReadEmissionRequest_builder{OperationId: id}.Build())
			if err != nil || at.GetState().GetOperationId() != "" || at.GetOperation().GetStage() != v.EmissionOperation_STAGE_ABORTED {
				t.Fatal("the failed change keeps the events closed:", at, err)
			}
			if err := next.accounts.Delete(ctx, id); err != nil {
				t.Fatal(err)
			}
		}
		// Without those events, a new operation succeeds.
		changeEmission(t, next.app, "again")
		next.wantOpen(t, "a")
	})
}

// A required handler that stores events of the stream type whose upcaster
// changes cannot finish while they are closed. The change says so. Aborting it
// lets the handler go on, and then another operation succeeds.
// endingRead ends the context of its caller while it reads the contract.
type endingRead struct {
	urdr.Cell
	end atomic.Pointer[context.CancelFunc]
}

func (c *endingRead) ReadEmission(ctx context.Context, r *v.ReadEmissionRequest) (*v.ReadEmissionResponse, error) {
	if end := c.end.Swap(nil); end != nil {
		(*end)()
		return nil, ctx.Err()
	}
	return c.Cell.ReadEmission(ctx, r)
}

func TestAbortingAChangeThatWaitsForItself(t *testing.T) {
	onEveryTransport(t, func(t *testing.T, open func(func(urdr.Cell) urdr.Cell) *deployment) {
		ctx := awaitCtx(t)
		reads := new(endingRead)
		release := func(upcast bool) *deployment {
			r := open(func(c urdr.Cell) urdr.Cell {
				if !upcast {
					return c
				}
				reads.Cell = c
				return reads
			})
			receipts := urdr.NewAction(r.app, "receipts", urdr.WithRequiredProcessing())
			urdr.On(receipts, r.accounts, (*testv1.AccountEvent).GetMoneyIn, "send-receipt", func(ctx context.Context, a urdr.ActionContext, _ *testv1.MoneyIn) error {
				_, err := r.deposit.Execute(ctx, withID(depositReq(a.ID, 1), "book"))
				if err == nil {
					r.note(a.ID)
				}
				return err
			})
			if upcast {
				r.accounts.Upcast("v1", centsInPlace)
			}
			return r
		}
		old := release(false)
		money := old.moneyIn()
		old.migrate(t)
		if err := money(ctx, "a"); err != nil {
			t.Fatal(err)
		}
		next := release(true)
		change, err := next.app.BeginEmissionChange(ctx, "v1")
		if err != nil {
			t.Fatal(err)
		}
		run(t, old.app)
		for {
			short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			err := change.Complete(short)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("the change did not wait:", err)
			}
			// It has the name of the group as soon as the Cell has refused the
			// activation, and then the error of its handler.
			if strings.Contains(err.Error(), `"receipts" fails at account-a version 1: `) && strings.Contains(err.Error(), "is closed while the emission contract changes") {
				break
			}
			if ctx.Err() != nil {
				t.Fatal("the error does not say why the handler fails:", err)
			}
		}
		ending, cancel := context.WithCancel(ctx)
		reads.end.Store(&cancel)
		if err := change.Complete(ending); !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), `"receipts"`) {
			t.Fatal("the error does not say what the change waited for:", err)
		}
		if got := old.notes(); len(got) != 0 {
			t.Fatal("the handler was done during the change:", got)
		}

		if err := next.app.AbortEmissionChange(ctx, "v1"); err != nil {
			t.Fatal(err)
		}
		urdrtest.Settle(t, old.app)
		if got := old.notes(); !slices.Equal(got, []string{"a"}) {
			t.Fatal("the handler did not go on after the abort:", got)
		}
		changeEmission(t, next.app, "v1-again")
		if res := deposit(t, next.fixture, "a", 1); res.State.Balance != 101+100 {
			t.Fatal("balance", res.State.Balance)
		}
	})
}
