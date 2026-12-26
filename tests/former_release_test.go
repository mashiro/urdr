package urdr_test

import (
	"context"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// formerCell is the Cell as a release sees it whose proto does not have the event
// Withdrawn yet. Two messages of one binary cannot have one name, so the union of
// that release has another one, which this Cell changes on the way.
type formerCell struct {
	urdr.Cell
	// contracts has the ID of a group's contract in the Cell under the one here.
	contracts *sync.Map
	// rules are the ones of the former release for the union of the later one.
	rules string
}

var (
	laterUnion  = string((*testv1.AccountEvent)(nil).ProtoReflect().Descriptor().FullName())
	formerUnion = string((*testv1.FormerAccountEvent)(nil).ProtoReflect().Descriptor().FullName())
	laterRules  = emission.Rules(v.EmissionType_builder{EventUnion: laterUnion}.Build())
	// convertingRules are of a release with an upcaster.
	convertingRules = emission.Rules(v.EmissionType_builder{EventUnion: laterUnion, Conversion: "1", AnyCase: true}.Build())
)

func inUnion(c *v.EmissionContract, from, to string) {
	for _, t := range c.GetTypes() {
		if t.GetEventUnion() == from {
			t.SetEventUnion(to)
		}
	}
}

func (c formerCell) ReadEmission(ctx context.Context, r *v.ReadEmissionRequest) (*v.ReadEmissionResponse, error) {
	out, err := c.Cell.ReadEmission(ctx, r)
	if err != nil {
		return nil, err
	}
	out = proto.CloneOf(out)
	inUnion(out.GetContract(), laterUnion, formerUnion)
	return out, nil
}

func (c formerCell) ExtendEmission(ctx context.Context, r *v.ExtendEmissionRequest) (*v.ExtendEmissionResponse, error) {
	r = proto.CloneOf(r)
	inUnion(r.GetDeclared(), formerUnion, laterUnion)
	out, err := c.Cell.ExtendEmission(ctx, r)
	if err != nil {
		return nil, err
	}
	out = proto.CloneOf(out)
	inUnion(out.GetContract(), laterUnion, formerUnion)
	return out, nil
}

func (c formerCell) CommitDecision(ctx context.Context, r *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	r = proto.CloneOf(r)
	r.GetEmission().SetRules(c.rules)
	return c.Cell.CommitDecision(ctx, r)
}

func (c formerCell) CommitAtomic(ctx context.Context, r *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	r = proto.CloneOf(r)
	for _, d := range r.GetDecisions() {
		d.GetEmission().SetRules(c.rules)
	}
	return c.Cell.CommitAtomic(ctx, r)
}

func (c formerCell) StartSubscriber(ctx context.Context, r *v.StartSubscriberRequest) (*v.StartSubscriberResponse, error) {
	own := r.GetContract()
	r = proto.CloneOf(r)
	for _, h := range r.GetContract().GetHandlers() {
		if h.GetEventUnion() == formerUnion {
			h.SetEventUnion(laterUnion)
		}
	}
	out, err := c.Cell.StartSubscriber(ctx, r)
	if err != nil {
		return nil, err
	}
	out = proto.CloneOf(out)
	if own != nil {
		c.contracts.Store(cellstate.ContractID(own), out.GetContractId())
		out.SetContractId(cellstate.ContractID(own))
	}
	return out, nil
}

func (c formerCell) PullDelivery(ctx context.Context, r *v.PullDeliveryRequest) (*v.PullDeliveryResponse, error) {
	if id, ok := c.contracts.Load(r.GetContractId()); ok {
		r = proto.CloneOf(r)
		r.SetContractId(id.(string))
	}
	return c.Cell.PullDelivery(ctx, r)
}

// oldAccount is the state of an account in the former release.
type oldAccount struct{ Account }

func (a oldAccount) Apply(e *testv1.FormerAccountEvent) oldAccount {
	switch e.WhichEvent() {
	case testv1.FormerAccountEvent_Opened_case:
		a.Open, a.Email = true, e.GetOpened().GetEmail()
	case testv1.FormerAccountEvent_Deposited_case:
		a.Balance += e.GetDeposited().GetAmount()
	case testv1.FormerAccountEvent_MoneyIn_case:
		a.Balance += e.GetMoneyIn().GetCents() / 100
	}
	return a
}

func (a oldAccount) Empty(id string) *accountRow { return a.Account.Empty(id) }

func oldDeposit(amount int64) []*testv1.FormerAccountEvent {
	return urdr.Events(testv1.FormerAccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: amount}.Build()}.Build())
}

// mostMoney is the most money that an account can have in these tests. A release
// that misses a withdrawal refuses too much, and the other way round for a
// release that decides on empty accounts.
const mostMoney = 10

func (a oldAccount) Deposit(_ context.Context, cmd *testv1.DepositRequest) ([]*testv1.FormerAccountEvent, error) {
	if a.Balance+cmd.GetAmount() > mostMoney {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "too much money")
	}
	return oldDeposit(cmd.GetAmount()), nil
}

func (a oldAccount) OpenOneOf(_ context.Context, cmd *testv1.OpenRequest, open []*accountRow) ([]*testv1.FormerAccountEvent, error) {
	if len(open) >= places {
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "%s has %d empty accounts", cmd.GetEmail(), len(open))
	}
	return urdr.Events(testv1.FormerAccountEvent_builder{Opened: testv1.Opened_builder{Email: cmd.GetEmail()}.Build()}.Build()), nil
}

type oldStream = urdr.Stream[oldAccount, *testv1.FormerAccountEvent]

// formerRelease is an App of the release that does not know withdrawals.
type formerRelease struct {
	app      *urdr.App
	accounts *oldStream
	deposit  *urdr.Command[oldAccount, *testv1.DepositRequest]
}

func newFormerRelease(cell urdr.Cell, opts ...func(*oldStream)) *formerRelease {
	return newFormerReleaseOf(cell, laterRules, opts...)
}

// newConvertingRelease returns a former release that takes every event but the ones it
// names for the oldest one, MoneyIn.
func newConvertingRelease(cell urdr.Cell, opts ...func(*oldStream)) *formerRelease {
	return newFormerReleaseOf(cell, convertingRules, append(opts, func(s *oldStream) {
		s.Upcast("1", func(e *testv1.FormerAccountEvent) *testv1.FormerAccountEvent {
			if e.HasOpened() || e.HasDeposited() {
				return e
			}
			return oldDeposit(e.GetMoneyIn().GetCents() / 100)[0]
		})
	})...)
}

func newFormerReleaseOf(cell urdr.Cell, rules string, opts ...func(*oldStream)) *formerRelease {
	app := urdr.New(formerCell{cell, new(sync.Map), rules})
	accounts := urdr.NewStream[oldAccount, *testv1.FormerAccountEvent](app, "account")
	for _, opt := range opts {
		opt(accounts)
	}
	return &formerRelease{app: app, accounts: accounts,
		deposit: urdr.NewCommand(accounts, (*testv1.DepositRequest).GetAccountId, oldAccount.Deposit,
			urdr.WithCommandID((*testv1.DepositRequest).GetCommandId, (*testv1.DepositRequest).SetCommandId), urdr.WithTargetRules[*testv1.DepositRequest]("test"), urdr.WithoutAuthorization)}
}

// start registers the release, as a process that starts does.
func (r *formerRelease) start(t *testing.T) {
	t.Helper()
	if err := r.app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// storeWithdrawal makes the new release store an event that the former one misses, in
// an account that had the money before.
func storeWithdrawal(t *testing.T, now *deployment, id string, amount int64) {
	t.Helper()
	for _, run := range []func() error{
		func() error { _, err := now.deposit.Execute(t.Context(), depositReq(id, amount)); return err },
		func() error { _, err := now.withdraw.Execute(t.Context(), withdrawReq(id, amount)); return err },
	} {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}
}
