package urdr_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/mashiro/urdr"
)

// TestAChangeOfTheRetentionRefusesNoCommand runs servers that keep outcomes for
// different times on one Cell, as a deployment does and a rollback too. Each
// request is sent to both, in either order, and decided once.
func TestAChangeOfTheRetentionRefusesNoCommand(t *testing.T) {
	t.Parallel()
	for name, retentions := range map[string][2]time.Duration{
		"longer":          {10 * time.Second, 24 * time.Hour},
		"shorter":         {24 * time.Hour, 10 * time.Second},
		"without end":     {10 * time.Second, 0},
		"for a time only": {0, 10 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := awaitCtx(t)
			db, former, reopen, _ := openDatabase(t, 4, retentions[0], 0)
			next, err := reopen(retentions[1])
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := next.Close(); err != nil {
					t.Error(err)
				}
			})
			releases := map[string]*fixture{}
			for release, c := range map[string]urdr.Cell{"former": former, "next": next} {
				releases[release] = newFixtureFor(db, func() urdr.Cell { return c })
			}
			releases["former"].migrate(t)
			orders := [][2]string{{"former", "next"}, {"next", "former"}}
			for i, order := range orders {
				for _, release := range order {
					if _, err := releases[release].open.Execute(ctx, openWith(fmt.Sprint("account-", i), "open", "")); err != nil {
						t.Errorf("sent to the %s release first: the %s release: %v", order[0], release, err)
					}
				}
			}
			wantEvents(t, releases["next"], len(orders), "requests to both releases")
		})
	}
}
