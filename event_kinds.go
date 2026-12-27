package urdr

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// A new release can store an event that a former one does not know, while both run.
// A state without that event is not what the stream has come to. The former release
// refuses to decide on it, and a process of the new one decides the command.

// Ignorable declares that a release that does not know the event may decide
// without it, such as a note that no decision depends on. Its own state and rows
// then lack the event. Without this, that release refuses commands on every stream
// that has the event, and those that decide on a list of the stream type (RowsBy),
// with ReasonEventUnknown.
//
// event is the getter of the event, such as (*orderv1.OrderEvent).GetNoted. The
// Cell keeps the declaration for good. It also lets a later release drop the event
// from its proto: declare it in one release, and drop it in the next.
func Ignorable[S State[S, E], E, V proto.Message](stream *Stream[S, E], event func(E) V) {
	stream.app.register("Ignorable of " + stream.typ)
	stream.rules.ignorable = append(stream.rules.ignorable, int32(selectedCase(stream.oneof, event).Number()))
}

// ReadsOnly declares that this release knows the event and stores none. Release
// this first, and the release that stores the event next. While they run beside
// each other, both know it, and no command is refused. A command of this release
// that decides the event fails with Internal and stores nothing.
func ReadsOnly[S State[S, E], E, V proto.Message](stream *Stream[S, E], event func(E) V) {
	stream.app.register("ReadsOnly of " + stream.typ)
	stream.rules.readsOnly = append(stream.rules.readsOnly, int32(selectedCase(stream.oneof, event).Number()))
}

// errOtherEvents is of a snapshot of a release that knows other events.
var errOtherEvents = errors.New("the snapshot leaves out other events than this release does")

// eventUnknown refuses a command that depends on an event of another release. It says
// if no process of such a release runs. The work of a handler waits for one in any case.
// id is the stream that has the event, or empty for a list.
func (a *App) eventUnknown(ctx context.Context, typ string, number int32, c *v.EmissionCase, id, where string) error {
	name := fmt.Sprintf("with the number %d", number)
	if c != nil {
		name = fmt.Sprintf("%q", c.GetName())
	}
	unknown := func(who string) *connect.Error {
		return connect.Errorf(connect.CodeUnavailable, "this release does not know the event %s of the stream type %q, which %s: %s", name, typ, where, who)
	}
	event := cellatomic.EventNeed{Type: typ, Number: number}
	if a.workIn(ctx).epoch == "" && a.nobodyKnows(ctx, typ, number) {
		// The first reason is the one that the caller sees (ReasonOf).
		err := cellatomic.WithReason(unknown("no running process does, and the command can be decided once a release runs that has the event"), cellatomic.EventKnownNowhereReason)
		return cellatomic.EventUnknown(err, event, id, a.source)
	}
	return cellatomic.EventUnknown(unknown("a process of the release that stores the event can decide the command"), event, id, a.source)
}

func isEventUnknown(err error) bool {
	return cellatomic.HasReason(err, cellatomic.EventUnknownReason)
}

// canHandle tells whether this process can handle what waits with this need. A decision
// may leave out an ignorable event that the process does not know.
func (a *App) canHandle(contract *v.EmissionContract, need string) bool {
	n, ok := cellatomic.ParseEventNeed(need)
	return ok && (a.knowsEvent(n.Type, n.Number) || !n.Code && emission.Case(contract, n.Type, n.Number).GetIgnorable())
}

func (a *App) knowsEvent(typ string, number int32) bool {
	return slices.ContainsFunc(a.emits, func(declare func() *v.EmissionType) bool {
		t := declare()
		return t.GetStreamType() == typ && slices.ContainsFunc(t.GetCases(), func(c *v.EmissionCase) bool { return c.GetNumber() == number })
	})
}

func isRemote(err error) bool {
	ce := new(connect.Error)
	return errors.As(err, &ce) && ce.IsRemote()
}

// decides tells whether what ctx reads is the ground for a decision or for the
// work of a handler.
func (a *App) decides(ctx context.Context) bool {
	_, command := engine.DecisionFrom(ctx)
	return command || a.workIn(ctx).epoch != ""
}

// findInContract looks for a case in the contract that this release cannot go on with. The
// contract can have changed since it was read.
func (a *App) findInContract(ctx context.Context, look func(*v.EmissionContract) (*v.EmissionCase, bool)) (*v.EmissionCase, bool, error) {
	view, err := a.emissionNow(ctx)
	if err != nil {
		return nil, false, err
	}
	c, found := look(view.contract)
	if found && (c == nil || time.Since(view.read) >= emissionRetry) {
		if view, err = a.readEmission(ctx, view); err != nil {
			return nil, false, err
		}
		c, found = look(view.contract)
	}
	return c, found, nil
}

// knows refuses a state that misses an event which matters.
func (s *Stream[S, E]) knows(ctx context.Context, id string, seen caseSet) error {
	missed := s.misses(seen)
	if len(missed) == 0 {
		return nil
	}
	var number int32
	c, found, err := s.app.findInContract(ctx, func(contract *v.EmissionContract) (*v.EmissionCase, bool) {
		for _, number = range missed {
			if c := emission.Case(contract, s.typ, number); !c.GetIgnorable() {
				return c, true
			}
		}
		return nil, false
	})
	if err != nil || !found {
		return err
	}
	return s.app.eventUnknown(ctx, s.typ, number, c, id, fmt.Sprintf("%q has", id))
}

// knows refuses the states that a command is to decide on.
func (c *Command[S, C]) knows(ctx context.Context, refs []store.StreamRef, seen []caseSet) error {
	for i, ref := range refs {
		if err := c.kept[i].knows(ctx, ref.ID, seen[i]); err != nil {
			return err
		}
	}
	return nil
}

// storable refuses events that this release has declared not to store.
func (c *Command[S, C]) storable(events [][]store.NewEvent) error {
	for i, batch := range events {
		for _, e := range batch {
			if c.kept[i].only(e.Number) && c.name != givenEvents {
				return connect.Errorf(connect.CodeInternal, "%s decided the event %q, which this release only reads (ReadsOnly)", c.name, e.Case)
			}
		}
	}
	return nil
}

// snapshotName is the version of the state that the stream has its snapshots under.
// Beside an ignorable event that this release does not know, they are its own:
// under one name, each release would replace those of the other and use none. What a
// snapshot leaves out is in the snapshot (unpack), so the name need not be exact.
func (s *Stream[S, E]) snapshotName() string {
	name := s.snapshotStateVersion()
	view := s.app.emitted.latest.Load()
	if name == "" || view == nil {
		return name
	}
	without := s.misses(emission.Ignored(view.contract, s.typ))
	if len(without) == 0 {
		return name
	}
	name += fmt.Sprintf("\x1e%d", without)
	if !cellatomic.ValidName(name) {
		name = fmt.Sprintf("\x1e%x", sha256.Sum256([]byte(name)))
	}
	return name
}

func (s *Stream[S, E]) only(number int32) bool {
	return slices.Contains(s.rules.readsOnly, number)
}

// known refuses rows that may miss a stream or be of a state that misses an event.
// Nothing in the rows tells of that.
func (l *listRows) known(ctx context.Context) error {
	cases := l.declared().GetCases()
	c, found, err := l.app.findInContract(ctx, func(contract *v.EmissionContract) (*v.EmissionCase, bool) {
		if unseen := emission.Unseen(contract, l.typ, cases); len(unseen) > 0 {
			return unseen[0], true
		}
		return nil, false
	})
	if err != nil || !found {
		return err
	}
	return l.app.eventUnknown(ctx, l.typ, c.GetNumber(), c, "", fmt.Sprintf("the rows of the list %q lack", l.name))
}

// known checks the rows that a command was decided on. It is called with every
// contract that the decision is sent under. The rows of a former release do not
// change when they come to lack an event. The command then needs other rows.
func (r *rowReads) known(ctx context.Context) error {
	for _, read := range r.all {
		l := r.app.lists[read.GetList()]
		if err := l.known(ctx); err != nil {
			return err
		}
		view, err := r.app.emissionNow(ctx)
		if err != nil {
			return err
		}
		for _, as := range view.contract.GetLists() {
			if as.GetStreamType() == l.typ && as.GetList() == l.name && as.GetVersion() == read.GetVersion() && len(emission.Unseen(view.contract, l.typ, as.GetCases())) > 0 {
				return cellatomic.WithReason(connect.Errorf(connect.CodeAborted, "the rows of the list %q lack an event since the command was decided", l.name), cellatomic.RowsChangedReason)
			}
		}
	}
	return nil
}

// openEvents tells the Cell that the App stores these events from now on. Only the
// first command of all releases that decides such an event does so.
func (a *App) openEvents(ctx context.Context, view *emissionView, decisions []*v.CommitDecisionRequest) (*emissionView, error) {
	for {
		stored := emission.Unused(view.contract, decisions)
		if len(stored) == 0 {
			return view, nil
		}
		_, err := a.cell.ExtendEmission(ctx, v.ExtendEmissionRequest_builder{SourceEpoch: a.cell.Epoch(), Declared: view.declared, RunningLists: a.runningLists(), Stored: stored}.Build())
		if err != nil {
			return nil, err
		}
		if view, err = a.readEmission(ctx, view); err != nil {
			return nil, err
		}
	}
}

// eventProblem returns why a rolling update to this release would make commands on
// the stream type fail, or nil. Releases of both sides run then. living are the
// processes that run now.
func (s *Stream[S, E]) eventProblem(contract *v.EmissionContract, living []*v.Process) error {
	if !emission.HasType(contract, s.typ) {
		return nil
	}
	var early, lacks, ahead []string
	behind := map[string]bool{}
	declared := s.declared().GetCases()
	known := make([]int32, len(declared))
	for i, c := range declared {
		known[i] = c.GetNumber()
		if emission.Case(contract, s.typ, c.GetNumber()) == nil && !c.GetIgnorable() && !s.only(c.GetNumber()) {
			early = append(early, strconv.Quote(c.GetName()))
		}
		if k := emission.Case(contract, s.typ, c.GetNumber()); k == nil || k.GetIgnorable() || c.GetIgnorable() || s.only(c.GetNumber()) {
			continue
		}
		waits := false
		for _, p := range living {
			if !knowsCase(p, s.typ, c.GetNumber(), true) {
				behind[p.GetId()], waits = true, true
			}
		}
		if waits {
			ahead = append(ahead, strconv.Quote(c.GetName()))
		}
	}
	for _, c := range emission.Unseen(contract, s.typ, known) {
		lacks = append(lacks, strconv.Quote(c.GetName()))
	}
	var problems []error
	if len(early) > 0 {
		problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "this release stores the events %s of the stream type %q, which no release has read before it: a process of a former release refuses commands on every stream that has one. "+
			"First release a version that only reads them (urdr.ReadsOnly), or declare an event that no decision depends on with urdr.Ignorable", strings.Join(early, ", "), s.typ))
	}
	if len(lacks) > 0 {
		problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "this release does not know the stored events %s of the stream type %q, and refuses commands on every stream that has one: "+
			"keep them, and if no decision depends on them, declare that with urdr.Ignorable in the release before the one that drops them", strings.Join(lacks, ", "), s.typ))
	}
	if len(ahead) > 0 {
		problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "this release stores the events %s of the stream type %q, and %d running processes do not know them yet: they would refuse commands on every stream that has one. "+
			"Finish the deployment of the release that only reads them first. A process that crashed counts for another minute", strings.Join(ahead, ", "), s.typ, len(behind)))
	}
	return errors.Join(problems...)
}

func (a *App) eventProblems(contract *v.EmissionContract, living []*v.Process) error {
	var problems []error
	for _, problem := range a.eventProblem {
		problems = append(problems, problem(contract, living))
	}
	if err := errors.Join(problems...); err != nil {
		return connect.NewError(connect.CodeFailedPrecondition, err.Error())
	}
	return nil
}
