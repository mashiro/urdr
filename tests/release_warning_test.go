package urdr_test

import (
	"context"
	"log"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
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
	if r.Message != "urdr: another release of this relay publishes different events" {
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
	account, audit := []string{"account"}, []string{"audit"}
	both := []string{"account", "audit"}
	v1, v2 := urdr.WithHandlerVersion(1), urdr.WithHandlerVersion(2)
	for name, c := range map[string]struct {
		// old and next are the stream types that the releases publish.
		old, next         []string
		oldOpts, nextOpts []urdr.GroupOption
		// except leaves the relay out of what the old process runs.
		except      bool
		here, there []string
	}{
		"an added stream":  {old: account, next: both, here: audit},
		"a removed stream": {old: both, next: account, there: audit},
		"the same version": {old: account, next: audit, oldOpts: []urdr.GroupOption{v1}, nextOpts: []urdr.GroupOption{v1}, here: audit, there: account},
		"another version":  {old: account, next: audit, oldOpts: []urdr.GroupOption{v1}, nextOpts: []urdr.GroupOption{v2}},
		"the same streams": {old: both, next: []string{"audit", "account"}, nextOpts: []urdr.GroupOption{urdr.WithWorkers(2)}},
		"not run there":    {old: account, next: audit, except: true},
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
			start := func(published, witness []string, except bool, opts []urdr.GroupOption) {
				app := urdr.New(f.another())
				streams := map[string]urdr.Exposed{}
				for _, typ := range both {
					streams[typ] = urdr.NewStream[Account, *testv1.AccountEvent](app, typ)
				}
				mailer := reacting.NewRelay(app, "mailer", opts...)
				for _, typ := range published {
					urdr.Publish(mailer, streams[typ])
				}
				last := reacting.NewRelay(app, "witness")
				for _, typ := range witness {
					urdr.Publish(last, streams[typ])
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
			start(c.next, account, false, c.nextOpts)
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
			here, _ := w.got[0]["more_events_here"].([]string)
			there, _ := w.got[0]["more_events_there"].([]string)
			if w.got[0]["reactor"] != "mailer" || !slices.Equal(types(here), c.here) || !slices.Equal(types(there), c.there) {
				t.Errorf("warning = %v, want mailer, %v here and %v there", w.got[0], c.here, c.there)
			}
		})
	}
}

// types returns the stream types of the sorted events.
func types(events []string) []string {
	var all []string
	for _, e := range events {
		typ, _, _ := strings.Cut(e, "/")
		all = append(all, typ)
	}
	return slices.Compact(all)
}
