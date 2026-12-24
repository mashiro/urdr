package urdr

import (
	"context"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// AppliedStatus says whether a generation of a tracked View has applied the
// events of a command. Every status but AppliedWaiting is final for the command,
// except that the application's database can also lose or regain data.
type AppliedStatus int

const (
	// AppliedUnknown is the zero status. Applied returns it with an error.
	AppliedUnknown AppliedStatus = iota
	// AppliedWaiting says that some event is neither applied nor lost yet.
	AppliedWaiting
	// AppliedAll says that the update of every event that the View applies has
	// committed. Later updates can have changed or removed the same rows.
	AppliedAll
	// AppliedNoTargets says that the command wrote events, and the View applies
	// none of them.
	AppliedNoTargets
	// AppliedNoWrites says that the command wrote no events.
	AppliedNoWrites
	// AppliedOutOfRange says that the generation started after an event of the
	// command and never gets it.
	AppliedOutOfRange
	// AppliedOmitted says that the update of an event was ruled out for good.
	AppliedOmitted
	// AppliedLost says that the View has passed an event without evidence in the
	// application's database, that this database has no record of the public
	// generation, or that the Cell no longer has an event it needs for the
	// answer. Rebuild the View.
	AppliedLost
	// AppliedDeleted says that a stream the command wrote to was deleted.
	AppliedDeleted
	// AppliedNotPublic says that no generation of the View is public, or one that
	// this process does not read. Only AppliedQuery reports it.
	AppliedNotPublic
)

// appliedStatuses gives each status its name, which an error of AppliedQuery
// carries as its reason, and the code of that error.
var appliedStatuses = map[AppliedStatus]struct {
	name string
	code connect.Code
	text string
}{
	AppliedWaiting:    {"VIEW_WAITING", connect.CodeUnavailable, "has not applied every event of this command yet"},
	AppliedAll:        {"VIEW_APPLIED", 0, "has applied every event of this command"},
	AppliedNoTargets:  {"VIEW_NO_TARGETS", connect.CodeFailedPrecondition, "applies no event of this command"},
	AppliedNoWrites:   {"VIEW_NO_WRITES", connect.CodeFailedPrecondition, "has nothing to apply, because this command wrote no events"},
	AppliedOutOfRange: {"VIEW_OUT_OF_RANGE", connect.CodeOutOfRange, "started after events of this command and never gets them"},
	AppliedOmitted:    {"VIEW_OMITTED", connect.CodeFailedPrecondition, "never applies an event of this command, which was omitted"},
	AppliedLost:       {"VIEW_EVIDENCE_LOST", connect.CodeDataLoss, "has lost evidence that it needs for an answer"},
	AppliedDeleted:    {"VIEW_STREAM_DELETED", connect.CodeFailedPrecondition, "cannot tell about a stream that was deleted"},
	AppliedNotPublic:  {"VIEW_NOT_PUBLIC", connect.CodeFailedPrecondition, "has no public generation that this process reads"},
}

func (s AppliedStatus) String() string {
	if d, ok := appliedStatuses[s]; ok {
		return d.name
	}
	return "VIEW_UNKNOWN"
}

// AppliedStatusOf returns why an AppliedQuery did not answer. It also works on
// the error that a Connect client gets, and returns AppliedUnknown for any other
// error.
func AppliedStatusOf(err error) AppliedStatus {
	for s, d := range appliedStatuses {
		if cellatomic.HasReason(err, d.name) {
			return s
		}
	}
	return AppliedUnknown
}

func (t *TrackedView[Tx]) statusError(s AppliedStatus) error {
	d := appliedStatuses[s]
	name := t.r.name
	if s == AppliedNotPublic {
		name = t.name
	}
	return cellatomic.WithReason(connect.Errorf(d.code, "%s %s", name, d.text), d.name)
}

// errEvidence reports that the application's database could not be read, which
// says nothing about the events.
func (t *TrackedView[Tx]) errEvidence(err error) error {
	if _, ok := engine.ContextCode(err); ok {
		return engine.Failure(err)
	}
	return connect.Errorf(connect.CodeUnavailable, "cannot read the evidence of %s", t.r.name).WithCause(err)
}

// question is a token as one generation sees it. It keeps the events that the
// generation has to apply, which never change.
type question struct {
	token     string
	positions []string
	resolved  bool
}

// answer is what a snapshot of the application's database adds to a question.
type answer struct {
	status AppliedStatus
	// public is the name of the public generation, or empty.
	public string
}

// Applied looks once whether this generation has applied every event of the
// command that returned token. It never waits, and it does not matter whether
// the generation is public. An error says that the question has no answer: the
// token is invalid, or the Cell or the application's database cannot be read.
//
// Await waits until the View has passed the events, which is no evidence that
// it applied them.
func (t *TrackedView[Tx]) Applied(ctx context.Context, token string) (AppliedStatus, error) {
	if token == "" {
		return AppliedUnknown, connect.NewError(connect.CodeInvalidArgument, "Applied needs the token of a command")
	}
	q := question{token: token}
	progress, err := t.progress(ctx, &q)
	if err != nil {
		return AppliedUnknown, undecided(err)
	}
	a, err := t.check(ctx, q, progress, nil)
	if err != nil {
		return AppliedUnknown, err
	}
	status, err := t.settled(ctx, token, a.status)
	return status, undecided(err)
}

// settled asks the Cell again before an answer that ends the question. The
// token can expire, the stream can be deleted and the Cell can be restored
// while the application's database is read. Evidence from before a restore says
// nothing about the Cell after it. Without a token only the restore counts.
func (t *TrackedView[Tx]) settled(ctx context.Context, token string, status AppliedStatus) (AppliedStatus, error) {
	if status == AppliedWaiting {
		return status, nil
	}
	var err error
	if token == "" {
		_, err = t.r.app.cell.ScanState(ctx, new(v1.ScanStateRequest))
	} else {
		_, err = t.passed(ctx, token)
	}
	if cellatomic.IsDeleted(err) {
		return AppliedDeleted, nil
	}
	if err != nil {
		return AppliedUnknown, err
	}
	return status, nil
}

// check compares the evidence with what progress returned earlier. Evidence
// commits before the View acknowledges an event. So when the Cell said that the
// events passed, a later snapshot without evidence means that it is lost.
//
// With read, only the public generation counts, and nothing else is checked while
// another one is public. Check calls read in the same snapshot when the
// generation has applied every event.
func (t *TrackedView[Tx]) check(ctx context.Context, q question, progress AppliedStatus, read func(Tx) error) (answer, error) {
	var out answer
	var refused, failed error
	err := t.db.Snapshot(ctx, func(tx Tx) error {
		out = answer{status: progress}
		undecided := progress == AppliedAll || progress == AppliedWaiting
		var positions []string
		if undecided {
			positions = q.positions
		}
		e, err := t.db.Evidence(ctx, tx, t.own(), positions)
		if err != nil {
			return err
		}
		if refused = t.accepts(e.Epoch); refused != nil {
			return refused
		}
		out.public = e.Public
		if read != nil && out.public != t.generation {
			return nil
		}
		if e.Generation != (ViewGeneration{}) {
			if refused = t.owns(e.Generation); refused != nil {
				return refused
			}
		} else if read != nil {
			out.status = AppliedLost
			return nil
		}
		if undecided {
			out.status = judge(positions, e.Results, progress == AppliedAll)
		}
		if read != nil && out.status == AppliedAll {
			failed = read(tx)
		}
		return failed
	})
	switch {
	case failed != nil && (codeChosen(failed) || connect.CodeOf(err) != connect.CodeUnavailable):
		return answer{}, queryFailure(failed)
	case refused != nil:
		return answer{}, refused
	case err != nil:
		return answer{}, t.errEvidence(err)
	}
	return out, nil
}

// judge combines the results of the positions. A lost or omitted event decides
// before one that can still be applied.
func judge(positions []string, results map[string]ViewResult, passed bool) AppliedStatus {
	status := AppliedAll
	for _, pos := range positions {
		switch results[pos] {
		case ViewApplied:
		case ViewErased:
			return AppliedDeleted
		case ViewOmitted:
			if status != AppliedLost {
				status = AppliedOmitted
			}
		default:
			if passed {
				status = AppliedLost
			} else if status == AppliedAll {
				status = AppliedWaiting
			}
		}
	}
	return status
}

// progress asks the Cell about the token and, once, for the events behind it.
// It returns AppliedAll when the View has passed all of them, so that only the
// evidence is left to check, and AppliedWaiting before that.
func (t *TrackedView[Tx]) progress(ctx context.Context, q *question) (AppliedStatus, error) {
	res, err := t.passed(ctx, q.token)
	if cellatomic.IsDeleted(err) {
		return AppliedDeleted, nil
	}
	if err != nil {
		return AppliedUnknown, err
	}
	status := AppliedWaiting
	switch res.GetStatus() {
	case v1.PassedResponse_STATUS_NO_WRITES:
		return AppliedNoWrites, nil
	case v1.PassedResponse_STATUS_OUT_OF_RANGE:
		return AppliedOutOfRange, nil
	case v1.PassedResponse_STATUS_PASSED:
		status = AppliedAll
	case v1.PassedResponse_STATUS_WAITING:
	case v1.PassedResponse_STATUS_UNSPECIFIED:
		return AppliedUnknown, connect.NewError(connect.CodeInternal, "the Cell does not say whether the events passed")
	}
	if !q.resolved {
		complete, err := t.resolve(ctx, q, res.GetWritten())
		if err != nil {
			return AppliedUnknown, err
		}
		if !complete {
			// The events were there when the command committed. Only deleting
			// the stream may remove them.
			if _, err := t.passed(ctx, q.token); cellatomic.IsDeleted(err) {
				return AppliedDeleted, nil
			} else if err != nil {
				return AppliedUnknown, err
			}
			return AppliedLost, nil
		}
	}
	if len(q.positions) == 0 {
		return AppliedNoTargets, nil
	}
	return status, nil
}

func (t *TrackedView[Tx]) passed(ctx context.Context, token string) (*v1.PassedResponse, error) {
	return t.r.app.cell.Passed(ctx, v1.PassedRequest_builder{Subscriber: t.r.name, Token: token}.Build())
}

// resolve finds the events that the View applies among those written. It
// reports false when the Cell does not have all of them.
func (t *TrackedView[Tx]) resolve(ctx context.Context, q *question, written []*v1.WrittenRange) (bool, error) {
	if len(written) == 0 {
		return false, connect.NewError(connect.CodeFailedPrecondition, "upgrade the Cell server: it does not say which events a command wrote")
	}
	var positions []string
	for _, w := range written {
		p, ok := t.projections[w.GetStreamType()]
		if !ok {
			continue
		}
		for next := w.GetFirstVersion(); next <= w.GetLastVersion(); {
			page, err := t.r.app.cell.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{
				StreamType: w.GetStreamType(), StreamId: w.GetStreamId(),
				AfterVersion: next - 1, BeforeVersion: w.GetLastVersion() + 1,
			}.Build())
			if err != nil {
				return false, err
			}
			if len(page.GetRecords()) == 0 {
				return false, nil
			}
			for _, r := range page.GetRecords() {
				rec, err := celltail.Decode(r)
				if err != nil {
					return false, err
				}
				if rec.Stream != (store.StreamRef{Type: w.GetStreamType(), ID: w.GetStreamId()}) || rec.Version != next {
					return false, nil
				}
				taken, err := p.takes(rec)
				if err != nil {
					return false, queryFailure(err)
				}
				if taken {
					positions = append(positions, rec.Position)
				}
				next++
			}
		}
	}
	q.positions, q.resolved = positions, true
	return true, nil
}

// AppliedHandler answers a query from a tracked View after checking that the
// View has applied a command. It is another type than Handler, so that a query
// declared to need this check cannot be served without it.
type AppliedHandler[Q, R proto.Message] func(ctx context.Context, q Q) (R, error)

// AppliedOption configures AppliedQuery.
type AppliedOption[Tx any, Q, R proto.Message] func(*appliedQuery[Tx, Q, R])

type appliedQuery[Tx any, Q, R proto.Message] struct {
	generations []readGeneration[Tx, Q, R]
}

type readGeneration[Tx any, Q, R proto.Message] struct {
	view *TrackedView[Tx]
	read func(context.Context, Tx, Q) (R, error)
}

func (o *appliedQuery[Tx, Q, R]) add(view *TrackedView[Tx], read func(context.Context, Tx, Q) (R, error)) {
	if view == nil || read == nil {
		panic("urdr: AppliedQuery needs a View and a function that reads it")
	}
	if len(o.generations) > 0 && o.generations[0].view.name != view.name {
		panic(fmt.Sprintf("urdr: AppliedQuery reads generations of one View, not of %q and %q", o.generations[0].view.name, view.name))
	}
	if slices.ContainsFunc(o.generations, func(g readGeneration[Tx, Q, R]) bool { return g.view.generation == view.generation }) {
		panic("urdr: AppliedQuery reads " + view.r.name + " twice")
	}
	o.generations = append(o.generations, readGeneration[Tx, Q, R]{view, read})
}

// WithGeneration lets the query also answer from another generation of the View
// while that one is public. Both generations must be in the same database.
func WithGeneration[Tx any, Q, R proto.Message](view *TrackedView[Tx], read func(ctx context.Context, tx Tx, q Q) (R, error)) AppliedOption[Tx, Q, R] {
	return func(o *appliedQuery[Tx, Q, R]) { o.add(view, read) }
}

// AppliedQuery makes a query RPC that answers from the public generation of a
// tracked View, once that generation has applied the command whose token after
// returns. An empty token waits for nothing.
//
// Read gets the transaction in which the evidence and the public generation
// were checked, so what it reads includes the update. It must not write. No
// transaction stays open while the query waits.
//
// The query asks the Cell about the public generation alone, so the trouble of
// another one does not reach it. It also asks after the read, with an empty
// token too, whether the Cell was restored meanwhile, and does not answer
// without the Cell. It fails with a reason, which AppliedStatusOf
// returns, when waiting cannot help: no generation is public, the View applies
// none of the events, never gets one of them, has omitted one, or lost its
// evidence. It never falls back to an answer without
// the evidence. An application's database that cannot be read is Unavailable.
func AppliedQuery[Tx any, Q, R proto.Message](
	view *TrackedView[Tx],
	after func(Q) string,
	read func(ctx context.Context, tx Tx, q Q) (R, error),
	opts ...AppliedOption[Tx, Q, R],
) AppliedHandler[Q, R] {
	if after == nil {
		panic("urdr: AppliedQuery needs the token's getter")
	}
	var o appliedQuery[Tx, Q, R]
	o.add(view, read)
	for _, opt := range opts {
		opt(&o)
	}
	return func(ctx context.Context, q Q) (R, error) {
		var zero R
		r, err := o.answer(ctx, after(q), q)
		if err != nil {
			return zero, queryFailure(undecided(err))
		}
		return r, nil
	}
}

func (o *appliedQuery[Tx, Q, R]) answer(ctx context.Context, token string, q Q) (R, error) {
	var out R
	questions := make([]question, len(o.generations))
	first := o.generations[0].view
	// Without a token there is nothing to wait for. The check finds out which
	// generation is public.
	public := first.generation
	var err error
	if token != "" {
		public, err = first.public(ctx)
	}
	for err == nil {
		at := slices.IndexFunc(o.generations, func(g readGeneration[Tx, Q, R]) bool { return g.view.generation == public })
		if at < 0 {
			// This is no question about the command, so the token does not count.
			status, err := first.settled(ctx, "", AppliedNotPublic)
			if err != nil {
				return out, err
			}
			return out, first.statusError(status)
		}
		g, asked := o.generations[at], &questions[at]
		asked.token = token
		progress := AppliedAll
		if token != "" {
			progress, err = g.view.progress(ctx, asked)
		}
		var a answer
		if err == nil {
			a, err = g.view.check(ctx, *asked, progress, func(tx Tx) (err error) {
				out, err = g.read(ctx, tx, q)
				return err
			})
			if err != nil {
				return out, err
			}
			if a.public != public {
				public = a.public
				continue
			}
			a.status, err = g.view.settled(ctx, token, a.status)
		}
		switch {
		case token != "" && connect.CodeOf(err) == connect.CodeUnavailable:
			// Wait for a Cell that is away, as Await does. Another generation can
			// become public meanwhile.
			if !remotePause(ctx) {
				return out, ctx.Err()
			}
			public, err = first.public(ctx)
		case err != nil:
			return out, err
		case a.status == AppliedAll:
			return out, nil
		case a.status != AppliedWaiting:
			return out, g.view.statusError(a.status)
		case !remotePause(ctx):
			return out, ctx.Err()
		}
	}
	return out, err
}

// public returns the name of the View's public generation, or nothing.
func (t *TrackedView[Tx]) public(ctx context.Context) (name string, err error) {
	var refused error
	err = t.db.Snapshot(ctx, func(tx Tx) error {
		e, err := t.db.Evidence(ctx, tx, t.own(), nil)
		if err != nil {
			return err
		}
		name, refused = e.Public, t.accepts(e.Epoch)
		return nil
	})
	if refused != nil {
		return "", refused
	}
	if err != nil {
		return "", t.errEvidence(err)
	}
	return name, nil
}
