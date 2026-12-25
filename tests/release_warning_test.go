package urdr_test

import (
	"context"
	"log"
	"log/slog"
	"slices"
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

// warnings keeps the attributes of the warnings about mixed releases.
type warnings struct {
	slog.Handler
	mu  sync.Mutex
	got []map[string]any
}

func (w *warnings) Enabled(context.Context, slog.Level) bool { return true }

func (w *warnings) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "urdr: another release of this reactor has different handlers" {
		return nil
	}
	attrs := map[string]any{}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	w.mu.Lock()
	defer w.mu.Unlock()
	w.got = append(w.got, attrs)
	return nil
}

func (w *warnings) WithAttrs([]slog.Attr) slog.Handler { return w }
func (w *warnings) WithGroup(string) slog.Handler      { return w }

// Not parallel: it replaces slog's default logger.
func TestReleasesWithDifferentHandlersAreReported(t *testing.T) {
	type register = func(*urdr.Reactor, *urdr.Stream[Account, *testv1.AccountEvent])
	opened := func(r *urdr.Reactor, s *urdr.Stream[Account, *testv1.AccountEvent]) {
		urdr.ReactTo(r, s, (*testv1.AccountEvent).GetOpened, func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Opened) error { return nil })
	}
	deposited := func(r *urdr.Reactor, s *urdr.Stream[Account, *testv1.AccountEvent]) {
		urdr.ReactTo(r, s, (*testv1.AccountEvent).GetDeposited, func(context.Context, urdr.Reaction[*testv1.AccountEvent], *testv1.Deposited) error { return nil })
	}
	v1, v2 := urdr.WithHandlerVersion(1), urdr.WithHandlerVersion(2)
	for name, c := range map[string]struct {
		old, next         []register
		oldOpts, nextOpts []urdr.ReactorOption
		// except leaves the reactor out of what the old process runs.
		except      bool
		here, there []string
	}{
		"an added event":    {old: []register{opened}, next: []register{opened, deposited}, here: []string{"account/deposited"}},
		"a removed event":   {old: []register{opened, deposited}, next: []register{opened}, there: []string{"account/deposited"}},
		"a second handler":  {old: []register{opened}, next: []register{opened, opened}, here: []string{"account/opened"}},
		"the same version":  {old: []register{opened}, next: []register{deposited}, oldOpts: []urdr.ReactorOption{v1}, nextOpts: []urdr.ReactorOption{v1}, here: []string{"account/deposited"}, there: []string{"account/opened"}},
		"another version":   {old: []register{opened}, next: []register{deposited}, oldOpts: []urdr.ReactorOption{v1}, nextOpts: []urdr.ReactorOption{v2}},
		"the same handlers": {old: []register{opened, deposited}, next: []register{deposited, opened}, nextOpts: []urdr.ReactorOption{urdr.WithWorkers(2)}},
		"not run there":     {old: []register{opened}, next: []register{deposited}, except: true},
	} {
		t.Run(name, func(t *testing.T) {
			logger, writer, flags := slog.Default(), log.Writer(), log.Flags()
			t.Cleanup(func() {
				slog.SetDefault(logger)
				log.SetOutput(writer)
				log.SetFlags(flags)
			})
			w := &warnings{}
			slog.SetDefault(slog.New(w))
			f := newFixture(t)
			f.migrate(t)
			// The witness always differs and is checked last, so that its
			// warning ends the check of the mailer.
			start := func(handlers, witness []register, except bool, opts []urdr.ReactorOption) {
				app := urdr.New(f.another())
				accounts := urdr.NewStream[Account, *testv1.AccountEvent](app, "account")
				mailer := urdr.NewReactor(app, "mailer", opts...)
				for _, h := range handlers {
					h(mailer, accounts)
				}
				last := urdr.NewReactor(app, "witness")
				for _, h := range witness {
					h(last, accounts)
				}
				if err := app.Migrate(awaitCtx(t)); err != nil {
					t.Fatal(err)
				}
				var only []urdr.RunOption
				if except {
					only = append(only, urdr.Except(mailer))
				}
				urdrtest.Run(t, app, only...)
			}
			start(c.old, nil, c.except, c.oldOpts)
			eventually(t, "the old process records its handlers", func() bool {
				entries, err := readRegistry(awaitCtx(t), f.cell)
				if err != nil {
					t.Fatal(err)
				}
				return slices.ContainsFunc(entries, func(e store.RegistryEntry) bool {
					return e.Kind == store.KindHandlers && e.Name == "witness"
				})
			})
			start(c.next, []register{opened}, false, c.nextOpts)
			eventually(t, "the new process reports the old one", func() bool {
				w.mu.Lock()
				defer w.mu.Unlock()
				return slices.ContainsFunc(w.got, func(a map[string]any) bool { return a["reactor"] == "witness" })
			})
			w.mu.Lock()
			defer w.mu.Unlock()
			want := 1
			if c.here != nil || c.there != nil {
				want = 2
			}
			if len(w.got) != want {
				t.Fatalf("warnings = %v, want %d", w.got, want)
			}
			if want == 1 {
				return
			}
			here, _ := w.got[0]["more_handlers_here"].([]string)
			there, _ := w.got[0]["more_handlers_there"].([]string)
			if w.got[0]["reactor"] != "mailer" || !slices.Equal(here, c.here) || !slices.Equal(there, c.there) {
				t.Errorf("warning = %v, want mailer, %v here and %v there", w.got[0], c.here, c.there)
			}
		})
	}
}
