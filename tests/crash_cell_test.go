//go:build unix

package urdr_test

import (
	"context"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/urdrtest"
)

const crashBeforeCellAck = "cell-before-ack"

type beforeAck struct {
	urdr.Cell
	crash func(string)
}

func (c *beforeAck) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	c.crash(crashBeforeCellAck)
	return c.Cell.Ack(ctx, r)
}

func crashCellApp(c urdr.Cell, path string) (*fixture, *urdr.Action) {
	f := accountFixture(nil, nil, urdr.New(c))
	mailer := urdr.NewAction(f.app, "mailer")
	reacting.OnEvery(mailer, f.accounts, "mailer", func(ctx context.Context, r reacting.Event[*testv1.AccountEvent]) error {
		if r.ID != "a" {
			return nil
		}
		if err := urdr.Step(ctx, r.A, "mail", func(context.Context) error { return mail(path, r.Position) }); err != nil {
			return err
		}
		_, _, err := f.deposit.Send(ctx, r.A, "bonus", depositReq("b", 1))
		return err
	})
	return f, mailer
}

func crashCellBeforeAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	child := newCrashed(t)
	c := child.cell
	f, mailer := crashCellApp(c, child.mails)
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	out, err := f.deposit.Execute(ctx, depositReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	child.crash(t, crashBeforeCellAck)
	if got := mails(t, child.mails); len(got) != 1 || got[0] != endOf(t, out.Token) {
		t.Fatal(got)
	}
	passed, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "mailer", Token: out.Token}.Build())
	if err != nil || passed.GetStatus() != v.PassedResponse_STATUS_WAITING {
		t.Fatal(passed, err)
	}
	urdrtest.Run(t, f.app)
	if err := mailer.Await(ctx, out.Token); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	b, n, err := f.accounts.StateAt(ctx, "b", 0)
	if err != nil || n != 1 || b.Balance != 1 || len(mails(t, child.mails)) != 1 {
		t.Fatal(b, n, err)
	}
}
