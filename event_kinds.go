package urdr

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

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

// ReadsOnly declares that this release knows the event and stores none. Release
// this first, and the release that stores the event next. While they run beside
// each other, both know it, and no command is refused. A command of this release
// that decides the event fails with Internal and stores nothing.
func ReadsOnly[S State[S, E], E, V proto.Message](stream *Stream[S, E], event func(E) V) {
	stream.app.register("ReadsOnly of " + stream.typ)
	stream.rules.readsOnly = append(stream.rules.readsOnly, int32(selectedCase(stream.oneof, event).Number()))
}

// errOtherEvents is of a snapshot of a release that knows other events.
var errOtherEvents = errors.New("the snapshot has events that this release does not know")

// eventUnknown refuses a command that depends on an event of another release, which
// the stream has.
func (a *App) eventUnknown(typ string, number int32, c *v.EmissionCase, id string) error {
	name := fmt.Sprintf("with the number %d", number)
	if c != nil {
		name = fmt.Sprintf("%q", c.GetName())
	}
	return cellatomic.EventUnknown(connect.Errorf(connect.CodeUnavailable,
		"this release does not know the event %s of the stream type %q, which %q has: a process of the release that stores the event can decide the command", name, typ, id),
		cellatomic.EventNeed{Type: typ, Number: number}, id, a.source)
}

func isEventUnknown(err error) bool {
	return cellatomic.HasReason(err, cellatomic.EventUnknownReason)
}

// canHandle tells whether this process can handle what waits with this need.
func (a *App) canHandle(need string) bool {
	n, ok := cellatomic.ParseEventNeed(need)
	return ok && a.knowsEvent(n.Type, n.Number)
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

// caseInContract returns a case that this release does not know, or nil if the contract
// does not have it. The contract can have changed since it was read.
func (a *App) caseInContract(ctx context.Context, typ string, number int32) (*v.EmissionCase, error) {
	view, err := a.emissionNow(ctx)
	if err != nil {
		return nil, err
	}
	c := emission.Case(view.contract, typ, number)
	if c == nil {
		if view, err = a.readEmission(ctx, view); err != nil {
			return nil, err
		}
		c = emission.Case(view.contract, typ, number)
	}
	return c, nil
}

// knows refuses a state that misses an event.
func (s *Stream[S, E]) knows(ctx context.Context, id string, seen caseSet) error {
	missed := s.misses(seen)
	if len(missed) == 0 {
		return nil
	}
	c, err := s.app.caseInContract(ctx, s.typ, missed[0])
	if err != nil {
		return err
	}
	return s.app.eventUnknown(s.typ, missed[0], c, id)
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

func (s *Stream[S, E]) only(number int32) bool {
	return slices.Contains(s.rules.readsOnly, number)
}

// eventProblem returns why a rolling update to this release would make commands on
// the stream type fail, or nil. Releases of both sides run then.
func (s *Stream[S, E]) eventProblem(contract *v.EmissionContract) error {
	if !emission.HasType(contract, s.typ) {
		return nil
	}
	var early, lacks []string
	declared := s.declared().GetCases()
	known := make([]int32, len(declared))
	for i, c := range declared {
		known[i] = c.GetNumber()
		if emission.Case(contract, s.typ, c.GetNumber()) == nil && !s.only(c.GetNumber()) {
			early = append(early, strconv.Quote(c.GetName()))
		}
	}
	for _, c := range emission.Unseen(contract, s.typ, known) {
		lacks = append(lacks, strconv.Quote(c.GetName()))
	}
	var problems []error
	if len(early) > 0 {
		problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "this release stores the events %s of the stream type %q, which no release has read before it: a process of a former release refuses commands on every stream that has one. "+
			"First release a version that only reads them (urdr.ReadsOnly)", strings.Join(early, ", "), s.typ))
	}
	if len(lacks) > 0 {
		problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "this release does not know the events %s, which the emission contract has for the stream type %q, and refuses commands on every stream that has one: keep them", strings.Join(lacks, ", "), s.typ))
	}
	return errors.Join(problems...)
}

func (a *App) eventProblems(contract *v.EmissionContract) error {
	var problems []error
	for _, problem := range a.eventProblem {
		problems = append(problems, problem(contract))
	}
	if err := errors.Join(problems...); err != nil {
		return connect.NewError(connect.CodeFailedPrecondition, err.Error())
	}
	return nil
}
