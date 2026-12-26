package urdr_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// TestAChangeOfTheRetentionRefusesNoCommand runs servers that keep outcomes for
// different times on one Cell, as a deployment does and a rollback too. A
// request that was prepared by either is sent to both, in either order, by a
// client that asks for a contract and by one that has a fixed one.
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
			clients := map[string]*urdr.CommandClient[*testv1.OpenRequest, *testv1.OpenResponse]{}
			for release, c := range map[string]urdr.Cell{"former": former, "next": next} {
				f := newFixtureFor(db, func() urdr.Cell { return c })
				if release == "former" {
					f.migrate(t)
				}
				releases[release] = f
				clients[release] = testv1.NewAccountServiceOpenClient(path(t, "http", f, serveOpen(f.open)).commands)
			}
			sent := 0
			for from, preparing := range clients {
				contract, err := preparing.Contract(ctx, openReq("any", ""))
				if err != nil {
					t.Fatal(err)
				}
				fixed, err := preparing.WithContract(contract)
				if err != nil {
					t.Fatal(err)
				}
				for how, prepare := range map[string]func(*testv1.OpenRequest) (*testv1.OpenRequest, error){
					"asked": func(r *testv1.OpenRequest) (*testv1.OpenRequest, error) { return preparing.Prepare(ctx, r) },
					"fixed": fixed.PrepareFixed,
				} {
					for _, order := range [][2]string{{"former", "next"}, {"next", "former"}} {
						what := fmt.Sprintf("%s by the %s release, sent to the %s one first", how, from, order[0])
						req, err := prepare(openReq(fmt.Sprintf("account-%d", sent), ""))
						if err != nil {
							t.Fatal(err)
						}
						for release, client := range clients {
							if d, err := client.Lookup(ctx, req); d != nil || err != nil {
								t.Errorf("%s: lookup on the %s release before = %v, %v", what, release, d, err)
							}
						}
						for _, release := range order {
							if _, err := clients[release].Execute(ctx, req); err != nil {
								t.Errorf("%s: the %s release: %v", what, release, err)
							}
						}
						for release, client := range clients {
							if d, err := client.Lookup(ctx, req); d == nil || err != nil {
								t.Errorf("%s: lookup on the %s release after = %v, %v", what, release, d, err)
							}
						}
						sent++
					}
				}
			}
			wantEvents(t, releases["next"], sent, "requests to both releases")
		})
	}
}
