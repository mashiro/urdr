package urdr

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// ActionOption configures On.
type ActionOption func(*actionOptions)

type actionOptions struct{ waits []viewWait }

// WithPublicView runs the handler only when a public generation of the View has
// applied the event. Both are read in one snapshot of the application's
// database, before the handler is called. The generation can lose its place
// while the handler runs.
//
// Name every generation that this release may meet: view and more are of one
// View and in one database. While another one is public, the events wait. A
// switch of the View (TrackedView.BeginSwitch) holds back the commands that
// store such events.
//
// A waiting event gives back its grant, and with it the worker and the
// connection. Its stream is parked, and the event is checked again within two
// seconds. That is no failure: WithMaxRetries does not count it, and Err does not
// report it. Reactor.Parked and the console show it as waiting. An event that the
// View omitted, or whose evidence it lost, does fail.
//
// Registration fails unless the View applies every event of the handler, from the
// first one that the Action gets on. The Cell keeps the condition with the
// contract of the Action. To add one later, use a new Action.
func WithPublicView[Tx any](view *TrackedView[Tx], more ...*TrackedView[Tx]) ActionOption {
	return waitFor(true, view, more)
}

// WithAppliedView runs the handler only when one of these generations of the
// View has applied the event, whether it is public or not. A switch of the View
// does not hold back commands for it. Otherwise it is like WithPublicView.
func WithAppliedView[Tx any](view *TrackedView[Tx], more ...*TrackedView[Tx]) ActionOption {
	return waitFor(false, view, more)
}

func waitFor[Tx any](public bool, view *TrackedView[Tx], more []*TrackedView[Tx]) ActionOption {
	if view == nil || slices.Contains(more, nil) {
		panic("urdr: an Action waits for a tracked View")
	}
	w := &trackedWait[Tx]{needsPublic: public, generations: append([]*TrackedView[Tx]{view}, more...)}
	for i, g := range w.generations {
		switch {
		case g.name != view.name:
			panic(fmt.Sprintf("urdr: an Action waits for generations of one View, not of %q and %q", view.name, g.name))
		case slices.ContainsFunc(w.generations[:i], func(o *TrackedView[Tx]) bool { return o.generation == g.generation }):
			panic("urdr: an Action waits for " + g.r.name + " twice")
		}
	}
	return func(o *actionOptions) { o.waits = append(o.waits, w) }
}

// viewWait is a View that a handler waits for, whatever its database is.
type viewWait interface {
	contract() *v.ViewWait
	app() *App
	// key is the same for waits that always have the same answer.
	key() string
	// look reads what the application's database knows about the positions in one
	// snapshot. An error says that it could not.
	look(ctx context.Context, positions []string) (map[string]viewLook, error)
	statusError(s AppliedStatus) error
}

// viewLook is what one snapshot says about one position.
type viewLook struct {
	status AppliedStatus
	// missing are the subscribers that can still apply it.
	missing []string
}

type trackedWait[Tx any] struct {
	needsPublic bool
	generations []*TrackedView[Tx]
}

func (w *trackedWait[Tx]) contract() *v.ViewWait {
	return v.ViewWait_builder{View: w.generations[0].name, Public: w.needsPublic}.Build()
}

func (w *trackedWait[Tx]) app() *App { return w.generations[0].r.app }

func (w *trackedWait[Tx]) key() string {
	names := []string{fmt.Sprint(w.needsPublic)}
	for _, g := range w.generations {
		names = append(names, g.r.name)
	}
	return strings.Join(names, " ") // No name has a space.
}

func (w *trackedWait[Tx]) statusError(s AppliedStatus) error { return w.generations[0].statusError(s) }

func (w *trackedWait[Tx]) look(ctx context.Context, positions []string) (map[string]viewLook, error) {
	first := w.generations[0]
	var out map[string]viewLook
	var refused error
	err := first.db.Snapshot(ctx, func(tx Tx) error {
		e, err := first.db.Evidence(ctx, tx, first.own(), nil)
		if err != nil {
			return err
		}
		if refused = first.accepts(e.Epoch); refused != nil {
			return refused
		}
		// A generation that this process cannot use may stand beside one that it
		// can. Only without that is it the reason to wait.
		var unusable error
		results := map[string]map[string]ViewResult{}
		for _, g := range w.generations {
			if w.needsPublic && g.generation != e.Public {
				continue
			}
			known, err := first.db.Evidence(ctx, tx, g.own(), positions)
			if err != nil {
				return err
			}
			if known.Generation != (ViewGeneration{}) {
				if err := g.owns(known.Generation); err != nil {
					unusable = err
					continue
				}
			}
			results[g.generation] = known.Results
		}
		if len(results) == 0 && unusable != nil {
			refused = unusable
			return refused
		}
		out = make(map[string]viewLook, len(positions))
		for _, pos := range positions {
			out[pos] = w.judge(results, pos)
		}
		return nil
	})
	if refused != nil {
		return nil, refused
	}
	if err != nil {
		return nil, first.errEvidence(err)
	}
	return out, nil
}

// judge combines what the generations that count know about a position.
func (w *trackedWait[Tx]) judge(results map[string]map[string]ViewResult, position string) viewLook {
	if len(results) == 0 {
		return viewLook{status: AppliedNotPublic}
	}
	out := viewLook{status: AppliedOmitted}
	for _, g := range w.generations {
		known, ok := results[g.generation]
		if !ok {
			continue
		}
		switch known[position] {
		case ViewApplied:
			return viewLook{status: AppliedAll}
		case ViewErased:
			return viewLook{status: AppliedDeleted}
		case ViewOmitted:
		default:
			out.status = AppliedWaiting
			out.missing = append(out.missing, g.r.name)
		}
	}
	return out
}

// handlerWait is a handler that runs only when its Views have applied an event.
type handlerWait struct {
	takes func(store.Record) bool
	on    []viewWait
}

// unmet is a View for which an event still waits, and why.
type unmet struct {
	on  viewWait
	was viewLook
	err error
}

// maxLook bounds the time that a grant waits for the application's database
// before it goes back.
const maxLook = 5 * time.Second

// unmetWaits checks the Views of all events of a grant before any handler runs,
// with one snapshot for each View.
func (r *Reactor) unmetWaits(ctx context.Context, records []store.Record) map[string][]unmet {
	if len(r.waits) == 0 {
		return nil
	}
	views := map[string]viewWait{}
	positions := map[string][]string{}
	for _, rec := range records {
		for _, h := range r.waits[rec.Stream.Type] {
			if !h.takes(rec) {
				continue
			}
			for _, w := range h.on {
				key := w.key()
				views[key] = w
				if !slices.Contains(positions[key], rec.Position) {
					positions[key] = append(positions[key], rec.Position)
				}
			}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, maxLook)
	defer cancel()
	out := map[string][]unmet{}
	for key, w := range views {
		looks, err := w.look(ctx, positions[key])
		for _, pos := range positions[key] {
			if l := looks[pos]; err != nil || l.status != AppliedAll {
				out[pos] = append(out[pos], unmet{w, l, err})
			}
		}
	}
	return out
}

// settle returns nil if the event at the position no longer waits. Otherwise it
// tells an event that goes on waiting from one that never stops, which fails.
func (r *Reactor) settle(ctx context.Context, position string, views []unmet) (waiting bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, maxLook)
	defer cancel()
	for _, u := range views {
		if u.err == nil && u.was.status == AppliedWaiting && r.allPassed(ctx, u.was.missing, position) {
			// A View commits its evidence before it passes an event. So a later
			// snapshot without evidence means that it is lost.
			looks, err := u.on.look(ctx, []string{position})
			if u.was, u.err = looks[position], err; err == nil && u.was.status == AppliedWaiting {
				u.was.status = AppliedLost
			}
		}
		switch {
		case u.err != nil:
			return true, u.err
		case u.was.status == AppliedAll:
		case u.was.status == AppliedWaiting || u.was.status == AppliedNotPublic:
			waiting, err = true, u.on.statusError(u.was.status)
		default:
			return false, u.on.statusError(u.was.status)
		}
	}
	return waiting, err
}

// allPassed tells whether every subscriber has passed the event. One that has
// not started or cannot be asked has not.
func (r *Reactor) allPassed(ctx context.Context, subscribers []string, position string) bool {
	for _, name := range subscribers {
		out, err := r.app.cell.PassedEvent(ctx, v.PassedEventRequest_builder{Subscriber: name, Position: position}.Build())
		if err != nil || !out.GetPassed() {
			return false
		}
	}
	return true
}

// addWaits registers the Views that a handler of an Action waits for, in the
// handler's contract too.
func (r *Reactor) addWaits(typ string, waits []viewWait, takes func(store.Record) bool) {
	if len(waits) == 0 {
		return
	}
	var fixed []*v.ViewWait
	for _, w := range waits {
		if w.app() != r.app {
			panic("urdr: the View and the Action belong to different applications")
		}
		c := w.contract()
		if slices.ContainsFunc(fixed, func(o *v.ViewWait) bool { return o.GetView() == c.GetView() }) {
			panic(fmt.Sprintf("urdr: a handler waits for the View %q twice", c.GetView()))
		}
		fixed = append(fixed, c)
	}
	slices.SortFunc(fixed, func(a, b *v.ViewWait) int { return strings.Compare(a.GetView(), b.GetView()) })
	handlers := r.contract.GetHandlers()
	handlers[len(handlers)-1].SetWaits(fixed)
	if r.waits == nil {
		r.waits = map[string][]handlerWait{}
	}
	r.waits[typ] = append(r.waits[typ], handlerWait{takes, waits})
}

// wait gives an event that waits for a View back to the Cell, or handles it as
// failed when waiting cannot help. It reports how the loop goes on: with the
// handlers of the event, with the next event, or not at all.
func (b *cellBatch) wait(ctx context.Context, rec store.Record, views []unmet) (ready, blocked bool, err error) {
	waiting, why := b.r.settle(ctx, rec.Position, views)
	if ctx.Err() != nil {
		return false, false, ctx.Err()
	}
	if why == nil {
		return true, false, nil
	}
	if !waiting {
		blocked, err = b.failed(ctx, rec, fmt.Errorf("%s at %s (%s version %d): %w", b.r.name, rec.Position, rec.Stream, rec.Version, why))
		return false, blocked, err
	}
	return false, b.parkEvent(rec, v.ParkedEvent_builder{Position: rec.Position, Error: errorText(why.Error()), Waiting: true}.Build()), nil
}
