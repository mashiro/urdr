package urdr_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

const depositsTable = `CREATE TABLE IF NOT EXISTS deposits (account_id text PRIMARY KEY, total bigint NOT NULL)`

func projectDeposits(ctx context.Context, tx *sql.Tx, e urdr.Envelope[*testv1.AccountEvent]) error {
	if e.Event.WhichEvent() != testv1.AccountEvent_Deposited_case {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO deposits (account_id, total) VALUES ($1, $2)
		ON CONFLICT (account_id) DO UPDATE SET total = deposits.total + $2`, e.ID, e.Event.GetDeposited().GetAmount())
	return err
}

func TestMigrateCreatesTheProjectionsTables(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.On(urdr.NewInline(f.app, "deposits", urdr.WithSchema(depositsTable)), f.accounts, projectDeposits)
	f.migrate(t)
	// Migrate runs the schema again, as each start of the application does.
	if err := f.app.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.deposit.Execute(ctx, depositReq("1", 5)); err != nil {
		t.Fatal(err)
	}
	var total int64
	if err := f.app.DB().QueryRowContext(ctx, `SELECT total FROM deposits WHERE account_id = '1'`).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 5 {
		t.Errorf("total = %d, want 5", total)
	}
}

func TestMigrateCreatesNothingWhenASchemaFails(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.NewBackground(f.app, "broken", urdr.WithSchema(`CREATE TABLE broken (`))
	err := f.app.Migrate(ctx)
	if err == nil || !strings.Contains(err.Error(), "projection broken") {
		t.Fatalf("Migrate: %v, want the broken projection's error", err)
	}
	if _, err := f.db.ExecContext(ctx, `SELECT count(*) FROM urdr_events`); err == nil {
		t.Error("urdr's tables were created")
	}
}
