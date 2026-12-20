//go:build unix

package urdr_test

import (
	"context"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store/postgres"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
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

func crashCellApp(c urdr.Cell, path string) (*fixture, *urdr.Reactor) {
	f := accountFixture(nil, nil, urdr.ConnectClient(c))
	mailer := urdr.NewReactor(f.app, "mailer")
	urdr.React(mailer, f.accounts, func(ctx context.Context, r urdr.Reaction[*testv1.AccountEvent]) error {
		if r.ID != "a" {
			return nil
		}
		if err := urdr.Step(ctx, r, "mail", func(context.Context) error { return mail(path, r.Position) }); err != nil {
			return err
		}
		return f.deposit.Schedule(ctx, r, "bonus", time.Now(), depositReq("b", 1))
	})
	return f, mailer
}

func crashCellBeforeAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	db := postgrestest.Pool(t)
	u, err := url.Parse(db.Config().ConnString())
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + db.Config().ConnConfig.Database
	c, err := postgres.NewCell(ctx, db, []string{"account"}, postgres.WithShards(4))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	}()
	child := &crashed{dsn: u.String(), mails: filepath.Join(t.TempDir(), "mail")}
	f, mailer := crashCellApp(c, child.mails)
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	out, err := f.deposit.Execute(ctx, depositReq("a", 1))
	if err != nil {
		t.Fatal(err)
	}
	first := out.Token
	child.crash(t, crashBeforeCellAck)
	if got := mails(t, child.mails); len(got) != 1 || got[0] != first {
		t.Fatal(got)
	}
	passed, err := c.Passed(ctx, v.PassedRequest_builder{Subscriber: "mailer", Token: first}.Build())
	if err != nil || passed.GetPassed() {
		t.Fatal(passed, err)
	}
	urdrtest.Run(t, f.app)
	if err := mailer.Await(ctx, first); err != nil {
		t.Fatal(err)
	}
	urdrtest.Settle(t, f.app)
	b, n, err := f.accounts.StateAt(ctx, "b", 0)
	if err != nil || n != 1 || b.Balance != 1 || len(mails(t, child.mails)) != 1 {
		t.Fatal(b, n, err)
	}
}
