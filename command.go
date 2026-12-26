package urdr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// Decide decides events from the stream's state and command. It may run several
// times for one command, also when its events are then discarded, so it does no
// I/O (Load does) and leaves nothing behind. Returning no events accepts the
// command and changes nothing. Returning a *connect.Error with a decision code,
// such as FailedPrecondition, rejects it.
type Decide[S State[S, E], E, C proto.Message] func(state S, ctx context.Context, cmd C) ([]E, error)

// Load loads external read-only input before deciding a command. It runs once,
// also when the command is decided again because its stream has changed. Only when
// rows that it has read with RowsBy have changed, all of it runs again, with
// whatever else it calls.
type Load[C proto.Message, I any] func(ctx context.Context, cmd C) (I, error)

// DecideWith is Decide receiving external input I loaded by Load.
type DecideWith[S State[S, E], E, C proto.Message, I any] func(state S, ctx context.Context, cmd C, in I) ([]E, error)

// Now returns the time a command is decided at: the same in its authorization,
// Load and handler, however often the handler runs for it. A test sets it with
// urdrtest.WithNow. It is not the events' Envelope.RecordedAt, which is taken
// when they are stored. Outside a command it is time.Now.
func Now(ctx context.Context) time.Time {
	if d, ok := engine.DecisionFrom(ctx); ok {
		return d.Now
	}
	return time.Now()
}

// StreamID returns the id of the stream a command decides on, also one that
// WithNewID made, in its authorization, Load and handler. For a command on two
// streams it is the first's, and Both has the two. Outside a command it is
// empty.
func StreamID(ctx context.Context) string {
	d, _ := engine.DecisionFrom(ctx)
	return d.StreamID
}

// deciding returns ctx for one run of a command on refs.
func deciding(ctx context.Context, refs []store.StreamRef) context.Context {
	return engine.WithDecision(ctx, engine.Decision{Now: time.Now(), StreamID: refs[0].ID})
}

// Command runs command message C against streams with combined state S.
type Command[S any, C proto.Message] struct {
	app          *App
	name         string
	commandID    func(C) string
	setCommandID func(C, string)
	authorize    func(context.Context, C) *connect.Error
	newID        [2]func() string
	expected     func(C) uint64
	requires     [2]requirement
	rules        string
	unnamedRules bool
	streams      func(C) []store.StreamRef
	fold         func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, []caseSet, bool, error)
	kept         []keptStream
	load         func(ctx context.Context, cmd C) (any, error)
	decide       func(ctx context.Context, state S, cmd C, in any) ([][]store.NewEvent, S, error)
	buildUniques func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent) ([]store.UniqueOp, error)
	// formerRows returns the rows of a state, which Apply can change in place.
	formerRows func(refs []store.StreamRef, before []uint64, state S) []*v.RowChange
	rowChanges func(ctx context.Context, refs []store.StreamRef, before []uint64, seen []caseSet, events [][]store.NewEvent, former []*v.RowChange, state S) ([]*v.RowChange, error)
	snapshot   func(refs []store.StreamRef, before []uint64, seen []caseSet, events [][]store.NewEvent, state S) []store.SnapshotWrite
}

type keptStream interface {
	seed(id string)
	snapshotName() string
	knows(ctx context.Context, id string, seen caseSet) error
	only(number int32) bool
}

// Result is the outcome of executing a command.
type Result[S any] struct {
	// Type and ID are the stream's, and Version its version after the command.
	// For a command on two streams (NewCommand2) they are the first's, and IDs
	// and Versions hold both in the command's order.
	Type     string
	ID       string
	IDs      []string
	Version  uint64
	Versions []uint64
	// Token is the opaque token for every event that this command wrote, to
	// pass to Await. A command without events has one too, which needs no
	// wait. It is not a position.
	Token string
	// State is the state after the command, a Both for a command on two
	// streams.
	State S
	// Decision is the record of the command that the Cell committed. Respond
	// puts it in the response. It is nil in urdrtest.React.
	Decision *v.Decision
	// Adopted is set by Send if another request was decided for the effect, as
	// after a change of the handler. The effect happens once, so this is the
	// outcome of that request, and the one of this call has not run. Decision
	// names its command. The other fields are of its streams. State is empty if
	// they are of other types than the ones of this command. If the request went to
	// another application (RemoteCommand), Token is empty too, and of two streams
	// only the first is in IDs. Its rejection does not have the reason.
	Adopted bool
}

// CommandOption configures a command.
//
// An application writes an option of its own as a generic function that
// applies urdr's options, and passes it by name: the function takes its
// command type from the command it configures.
//
//	func signedIn[C proto.Message](o *urdr.CommandOptions[C]) {
//		urdr.WithAuthorization(func(ctx context.Context, _ C) *connect.Error { ... })(o)
//	}
//
//	pay := orderv1.NewOrderServicePayCommand(orders, Order.Pay, signedIn)
//
// An option that needs state is a generic method, passed as a method value
// (staff.only).
type CommandOption[C proto.Message] func(*CommandOptions[C])

// CommandOptions is what the options of a command of C configure. Its
// fields are urdr's: an application names the type only to write an option
// of its own (see CommandOption).
type CommandOptions[C proto.Message] struct {
	commandID    func(C) string
	setCommandID func(C, string)
	authorize    func(context.Context, C) *connect.Error
	newID        [2]func() string
	expected     func(C) uint64
	requires     [2]requirement
	targetRules  []string
}

// requirement is what a command requires of a stream before it decides.
type requirement uint8

const (
	mustExist requirement = iota + 1
	mustNotExist
)

// WithExistingStream rejects the command with NotFound, without running its
// handler, when the stream has no events. The rejection is the command's
// decision, recorded under its command id as the handler's would be. Pass it
// by name. It replaces an earlier WithNewStream.
func WithExistingStream[C proto.Message](o *CommandOptions[C]) { o.requires[0] = mustExist }

// WithNewStream rejects the command with AlreadyExists, without running its
// handler, when the stream has events. It is otherwise as WithExistingStream,
// which it replaces.
func WithNewStream[C proto.Message](o *CommandOptions[C]) { o.requires[0] = mustNotExist }

// WithExistingSecondStream is WithExistingStream for the second stream of a
// command on two (NewCommand2). On a command on one stream it panics.
func WithExistingSecondStream[C proto.Message](o *CommandOptions[C]) { o.requires[1] = mustExist }

// WithNewSecondStream is WithNewStream for the second stream of a command on
// two (NewCommand2). On a command on one stream it panics.
func WithNewSecondStream[C proto.Message](o *CommandOptions[C]) { o.requires[1] = mustNotExist }

// WithCommandID configures command deduplication using field. set clears the
// identity on a clone when hashing the immutable payload; generated bindings
// supply both accessors.
func WithCommandID[C proto.Message](field func(C) string, set func(C, string)) CommandOption[C] {
	if field == nil || set == nil {
		panic("urdr: command id needs a getter and setter")
	}
	return func(o *CommandOptions[C]) { o.commandID = field; o.setCommandID = set }
}

// WithAuthorization checks who may run the command, before anything tells the
// caller whether the stream or a recorded outcome exists. It is checked on every
// call, a repeated command id included.
func WithAuthorization[C proto.Message](check func(context.Context, C) *connect.Error) CommandOption[C] {
	if check == nil {
		panic("urdr: WithAuthorization requires a check")
	}
	return func(o *CommandOptions[C]) { o.authorize = check }
}

// WithNewID makes a stream id with newID when the request leaves it empty. A
// request with a command id gets the same one each time, derived from that id
// without newID. Result.ID holds the id. The request the handler gets still
// has the empty one, as the events need no id (Envelope.ID): StreamID returns
// the one made. For a command on two streams (NewCommand2) it is the first
// stream's, and Both has the ids.
func WithNewID[C proto.Message](newID func() string) CommandOption[C] {
	return func(o *CommandOptions[C]) { o.newID[0] = newID }
}

// WithNewSecondID is WithNewID for the second stream of a command on two
// (NewCommand2). On a command on one stream it panics.
func WithNewSecondID[C proto.Message](newID func() string) CommandOption[C] {
	return func(o *CommandOptions[C]) { o.newID[1] = newID }
}

// WithExpectedVersion rejects the command with Aborted when the version in
// field is not the stream's, because someone changed the stream since the
// client read it. 0 expects nothing.
func WithExpectedVersion[C proto.Message](field func(C) uint64) CommandOption[C] {
	if field == nil {
		panic("urdr: WithExpectedVersion requires a field")
	}
	return func(o *CommandOptions[C]) { o.expected = field }
}

// NewID returns a time-sortable UUIDv7 stream identifier.
func NewID() string {
	return newRunID()
}

// NewCommand binds command message C to stream and handler decide.
func NewCommand[S State[S, E], E, C proto.Message](stream *Stream[S, E], id func(C) string, decide Decide[S, E, C], opts ...CommandOption[C]) *Command[S, C] {
	return NewCommandWith(stream, id, nil, func(state S, ctx context.Context, cmd C, _ struct{}) ([]E, error) {
		return decide(state, ctx, cmd)
	}, opts...)
}

// NewCommandWith binds command message C with an external Load function.
func NewCommandWith[S State[S, E], E, C proto.Message, I any](stream *Stream[S, E], id func(C) string, load Load[C, I], decide DecideWith[S, E, C, I], opts ...CommandOption[C]) *Command[S, C] {
	c := onStream(stream, id, decide)
	c.load = loader(load)
	return c.bind(opts, stream.typ)
}

// onStream returns a command on one stream, not bound to the App yet.
func onStream[S State[S, E], E, C proto.Message, I any](stream *Stream[S, E], id func(C) string, decide DecideWith[S, E, C, I]) *Command[S, C] {
	return &Command[S, C]{
		app:     stream.app,
		kept:    []keptStream{stream},
		streams: func(m C) []store.StreamRef { return []store.StreamRef{stream.ref(id(m))} },
		fold: func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, []caseSet, bool, error) {
			state, version, seen, cached, err := stream.foldAt(ctx, refs[0].ID, at(upTo, 0))
			return state, []uint64{version}, []caseSet{seen}, cached, err
		},
		decide: func(ctx context.Context, state S, cmd C, in any) ([][]store.NewEvent, S, error) {
			// Without a load function there is no input: its zero value.
			input, _ := in.(I)
			events, err := decide(state, ctx, cmd, input)
			if err != nil {
				return nil, state, err
			}
			out, state, err := apply(stream, state, events)
			return [][]store.NewEvent{out}, state, err
		},
		buildUniques: func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent) ([]store.UniqueOp, error) {
			return stream.uniqueOps(streams[0], versions[0], events[0])
		},
		formerRows: func(refs []store.StreamRef, before []uint64, state S) []*v.RowChange {
			return stream.formerRows(refs[0], before[0], state)
		},
		rowChanges: func(ctx context.Context, refs []store.StreamRef, before []uint64, seen []caseSet, events [][]store.NewEvent, former []*v.RowChange, state S) ([]*v.RowChange, error) {
			return stream.rowChanges(ctx, refs[0], before[0], seen[0], events[0], former, state)
		},
		snapshot: func(refs []store.StreamRef, before []uint64, seen []caseSet, events [][]store.NewEvent, state S) []store.SnapshotWrite {
			return stream.snapshot(refs[0], before[0], seen[0], events[0], state)
		},
	}
}

func loader[C proto.Message, I any](load Load[C, I]) func(ctx context.Context, cmd C) (any, error) {
	if load == nil {
		return nil
	}
	return func(ctx context.Context, cmd C) (any, error) {
		in, err := load(ctx, cmd)
		if err != nil {
			err = decision.Undecided(err)
			if ce := new(connect.Error); errors.As(err, &ce) {
				return nil, err
			}
			if _, ok := engine.ContextCode(err); ok {
				return nil, err
			}
			return nil, connect.NewError(connect.CodeUnavailable, "the command's input could not be loaded").WithCause(err)
		}
		return in, nil
	}
}

func at(upTo []uint64, i int) uint64 {
	if upTo == nil {
		return 0
	}
	if upTo[i] == 0 {
		return noVersion
	}
	return upTo[i]
}

func apply[S State[S, E], E proto.Message](stream *Stream[S, E], state S, events []E) ([]store.NewEvent, S, error) {
	out := make([]store.NewEvent, len(events))
	for i, e := range events {
		var err error
		if out[i], err = stream.encode(e); err != nil {
			return nil, state, err
		}
		if e, err = stream.decode(store.Record{Data: out[i].Data, Decoded: out[i].Decoded}); err != nil {
			return nil, state, err
		}
		state = state.Apply(e)
	}
	return out, state, nil
}

// bind registers the command on its App for the streams of types.
func (c *Command[S, C]) bind(opts []CommandOption[C], types ...string) *Command[S, C] {
	var zero C
	msg := zero.ProtoReflect().Type()
	c.name = string(msg.Descriptor().FullName())
	c.app.register("binding " + c.name)
	var o CommandOptions[C]
	for _, opt := range opts {
		opt(&o)
	}
	if (o.requires[1] != 0 || o.newID[1] != nil) && len(types) < 2 {
		panic(fmt.Sprintf("urdr: %s decides on one stream, and an option names a second", c.name))
	}
	c.newID = o.newID
	c.expected = o.expected
	c.requires = o.requires
	c.authorize = o.authorize
	c.commandID = o.commandID
	c.setCommandID = o.setCommandID
	c.rules = targetRules(types, c.newID, o.targetRules)
	c.unnamedRules = len(o.targetRules) == 0
	if c.unnamedRules && c.commandID != nil && decision.HasResend(msg.Descriptor()) {
		panic(fmt.Sprintf("urdr: %s has a urdr.v1.Resend, so its command must name how it chooses its streams (WithTargetRules)", c.name))
	}
	decode := func(s store.Scheduled) (C, error) {
		m := msg.New().Interface().(C)
		return m, proto.Unmarshal(s.Data, m)
	}
	chosen := func(s store.Scheduled) ([]store.StreamRef, error) {
		m, err := decode(s)
		if err != nil {
			return nil, err
		}
		return c.targets(s, m)
	}
	run := func(ctx context.Context, s store.Scheduled) (context.Context, error) {
		ctx, links := continuing(ctx, s.TraceContext)
		ctx, span := c.app.telemetry.tracer.Start(ctx, "urdr.scheduled "+c.name, trace.WithLinks(links...),
			trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("urdr.command", c.name)))
		defer span.End()
		m, err := decode(s)
		if err != nil {
			fail(span, err)
			return ctx, engine.Failure(err)
		}
		err = c.fire(withOrigin(ctx, s.Origin), m, s)
		if err != nil && !decision.Final(err) {
			fail(span, err)
		}
		return ctx, err
	}
	if !c.app.engine.Register(c.name, engine.Command{Targets: chosen, Run: run}) {
		panic(fmt.Sprintf("urdr: %s is already bound to a command", c.name))
	}
	c.app.commands[c.name] = boundCommand{msg: msg, streamTypes: slices.Compact(types)}
	return c
}

// Handler serves a command or query RPC.
type Handler[C, R proto.Message] func(ctx context.Context, req C) (R, error)

// Respond wraps a Command into a Connect Handler using respond. It puts the
// command's Decision in the response's field for one. A request with a
// urdr.v1.Resend field needs a response with a urdr.v1.Decision field.
func Respond[S any, C, R proto.Message](c *Command[S, C], respond func(Result[S]) R) Handler[C, R] {
	var zero R
	response := zero.ProtoReflect().Descriptor()
	var request C
	if decision.HasResend(request.ProtoReflect().Descriptor()) && !decision.HasDecision(response) {
		panic(fmt.Sprintf("urdr: %s has a urdr.v1.Resend, so %s needs a field for the urdr.v1.Decision", c.name, response.FullName()))
	}
	return func(ctx context.Context, req C) (R, error) {
		res, err := c.Execute(ctx, req)
		if err != nil {
			return zero, err
		}
		out := respond(res)
		if out.ProtoReflect().IsValid() {
			decision.Set(out, res.Decision)
		}
		return out, nil
	}
}

// Execute runs the command and returns its Result. DecisionOf tells whether an
// error is the command's recorded rejection. For any other error the outcome
// is not known, or the command was not decided. Try again with the same
// request, prepared beforehand (Prepare), or after any wait when it has no
// command id and the code is Aborted or Unavailable.
func (c *Command[S, C]) Execute(ctx context.Context, cmd C) (Result[S], error) {
	var key string
	if c.commandID != nil {
		if id := c.commandID(cmd); id != "" {
			key = appKey(id)
		}
	}
	return c.execute(ctx, cmd, key)
}

func appKey(id string) string { return "app/" + id }

// requestHash binds an idempotency key to the payload independently of
// the command ID, which may be assigned by the caller or an Action.
func (c *Command[S, C]) requestHash(cmd C, key string) ([]byte, error) {
	if key == "" {
		return nil, nil
	}
	return decision.Digest(cmd, c.setCommandID)
}

// named returns the streams of cmd, with ids made for those it names none for.
// The id of a stream made under a key is the same each time.
func (c *Command[S, C]) named(cmd C, key string) ([]store.StreamRef, error) {
	refs := c.streams(cmd)
	for i, ref := range refs {
		if ref.ID != "" {
			continue
		}
		if c.newID[i] == nil {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "the command names no %s id", ref.Type)
		}
		if key != "" {
			scope := key
			if i > 0 {
				// A command ID is unique within the first stream only.
				scope = idempotency.Key(key, refs[0].Type, refs[0].ID, 0, c.name)
			}
			refs[i].ID = idempotency.Key(scope, ref.Type, c.name, uint64(i), "stream")
		} else {
			refs[i].ID = c.newID[i]()
		}

		c.kept[i].seed(refs[i].ID)
	}
	return refs, nil
}

func (c *Command[S, C]) execute(ctx context.Context, cmd C, key string) (Result[S], error) {
	refs, err := c.named(cmd, key)
	if err != nil {
		return Result[S]{}, err
	}
	return c.run(ctx, cmd, attempt{refs: refs, key: key}, false)
}

// run executes a command whose streams and key are known.
func (c *Command[S, C]) run(ctx context.Context, cmd C, run attempt, authorizeOnce bool) (_ Result[S], err error) {
	refs, key := run.refs, run.key
	ctx = deciding(ctx, refs)
	ctx, observation := c.app.telemetry.startCommand(ctx, c.name, refs[0])
	defer func() {
		if _, ok := engine.ContextCode(err); ok {
			err = queryFailure(err)
		}
		observation.end(ctx, err)
	}()
	denial := c.authorized(ctx, cmd)
	observation.denied = denial != nil
	if err := distinct(refs); err != nil {
		return Result[S]{}, err
	}
	if len(refs) == 2 && observation.span.IsRecording() {
		observation.span.SetAttributes(attribute.String("urdr.stream.other", refs[1].String()))
	}
	if denial != nil && (!authorizeOnce || !engine.IsDecision(connect.CodeOf(denial))) {
		return Result[S]{}, denial
	}
	meta := store.Metadata{Command: c.name, RunID: newRunID(), Origin: originFrom(ctx)}
	if meta.CorrelationID == "" {
		meta.CorrelationID = meta.RunID
	}
	var expected uint64
	if c.expected != nil {
		expected = c.expected(cmd)
	}
	if run.hash == nil {
		if run.hash, err = c.requestHash(cmd, key); err != nil {
			return Result[S]{}, err
		}
	}
	if run, err = c.begin(ctx, cmd, run); err != nil {
		return Result[S]{}, err
	}
	var out Result[S]
	if run.queryOnly {
		out, err = c.query(ctx, run, &observation)
	} else {
		out, err = c.executeRemote(ctx, cmd, run, expected, meta, traceparent(ctx), authorizeOnce, denial, &observation)
	}
	if connect.CodeOf(err) == connect.CodeFailedPrecondition {
		for _, ref := range refs {
			c.app.cache.forgetStream(ref)
		}
	}
	return out, err
}

func distinct(refs []store.StreamRef) error {
	if len(refs) == 2 && refs[0] == refs[1] {
		return connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0])
	}
	return nil
}

func result[S any](refs []store.StreamRef, versions []uint64, token string, state S) Result[S] {
	ids := make([]string, len(refs))
	for i, r := range refs {
		ids[i] = r.ID
	}
	return Result[S]{
		Type:     refs[0].Type,
		ID:       refs[0].ID,
		IDs:      ids,
		Version:  versions[0],
		Versions: versions, Token: token, State: state,
	}
}

// required returns the rejection of a command whose streams, at the versions
// read, are not as it requires, or nil.
func (c *Command[S, C]) required(refs []store.StreamRef, versions []uint64) error {
	for i, ref := range refs {
		switch c.requires[i] {
		case mustExist:
			if versions[i] == 0 {
				return connect.Errorf(connect.CodeNotFound, "%s not found", ref)
			}
		case mustNotExist:
			if versions[i] != 0 {
				return connect.Errorf(connect.CodeAlreadyExists, "%s already exists", ref)
			}
		}
	}
	return nil
}

func (c *Command[S, C]) authorized(ctx context.Context, cmd C) error {
	if c.authorize == nil {
		return nil
	}
	if ce := c.authorize(ctx, cmd); ce != nil {
		return decision.Undecided(ce)
	}
	return nil
}

// Send runs the command on behalf of an Action's handler, once however often
// the handler runs for the event. effect names the send within the handler. The
// command ID derives from the event, the processing ID and effect, as
// ActionContext.Effect does, so keep the name fixed, and use each for one
// command of the event.
//
// The effect happens once. If a former release, or an earlier run of the handler,
// had another command or another request decided under the name, Send returns the
// outcome of that one (Result.Adopted) and does not run this one.
//
// The command is one of an App on the Action's Cell. Use a RemoteCommand for that
// of another Cell.
//
// rejected is the command's own refusal, for the handler to act on: ignoring it
// loses it. Return err for urdr to retry the event. It is any error without a
// recorded decision (DecisionOf), so also the conflict of a Unique claim, a
// failed Load or a deleted stream.
func (c *Command[S, C]) Send(ctx context.Context, a ActionContext, effect string, cmd C) (res Result[S], rejected *connect.Error, err error) {
	return c.send(ctx, a, effect, nil, cmd)
}

// SendItem is Send for one of several items of the event, which item tells
// apart, as ActionContext.ItemEffect does.
func (c *Command[S, C]) SendItem(ctx context.Context, a ActionContext, effect, item string, cmd C) (res Result[S], rejected *connect.Error, err error) {
	return c.send(ctx, a, effect, &item, cmd)
}

func (c *Command[S, C]) send(ctx context.Context, a ActionContext, effect string, item *string, cmd C) (res Result[S], rejected *connect.Error, err error) {
	if err := outsideSteps(ctx, "Send"); err != nil {
		return Result[S]{}, nil, err
	}
	if err := unprepared(cmd); err != nil {
		return Result[S]{}, nil, err
	}
	if !cellatomic.ValidName(effect) {
		return Result[S]{}, nil, connect.NewError(connect.CodeInvalidArgument, "invalid effect name")
	}
	stored := a.names.effect(effect)
	id, rc := a.effectKey(stored, item), a.c
	key := cellatomic.EffectPrefix + id
	// A RemoteCommand has the same effects.
	if !rc.once(id) {
		return Result[S]{}, nil, connect.Errorf(connect.CodeFailedPrecondition, "effect %q sends a second command, %s, for one event: name each effect, or use SendItem", effect, c.name)
	}
	defer func() {
		if err != nil {
			rc.forget(id)
		}
	}()
	ctx = withOrigin(rc.work.in(ctx), rc.origin)
	if rc.effects == nil {
		if err := c.sameCell(ctx, a); err != nil {
			return Result[S]{}, nil, err
		}
		var refs []store.StreamRef
		if refs, err = c.named(cmd, key); err == nil {
			err = usable(refs)
		}
		if err == nil {
			res, err = c.run(ctx, cmd, attempt{refs: refs, key: key, effect: a.effectSource()}, true)
		} else {
			res, err = c.sentBefore(ctx, cmd, key, a.effectSource(), err)
		}
		if cellatomic.HasReason(err, cellatomic.EffectSentReason) {
			res, err = finishSent[S](ctx, a, id, stored, item, c.name)
		}
	} else {
		refs := c.streams(cmd)
		err = rc.effects.Send(c.name, cmd, refs, c.newID, func() error { return c.authorized(deciding(ctx, refs), cmd) })
		if err == nil {
			res.Type, res.ID = refs[0].Type, refs[0].ID
			for _, ref := range refs {
				res.IDs = append(res.IDs, ref.ID)
			}
		}
	}
	return settled(res, err)
}

// sameCell refuses a send of another Cell's Action. The Cell of the command could
// not tell for how long the event can ask for the outcome.
func (c *Command[S, C]) sameCell(ctx context.Context, a ActionContext) error {
	id, err := c.app.identity(ctx)
	if err != nil {
		return undecided(err)
	}
	if at, err := store.ParsePosition(a.position); err != nil || at.Source != id.GetSource() {
		return connect.Errorf(connect.CodeFailedPrecondition, "the command %s belongs to an App on another Cell than the Action: send it with a RemoteCommand", c.name)
	}
	return nil
}

// finishSent is for an effect that another release began as a request to another
// application, which can be decided at any time. It finishes that send, and returns
// the decision about it as an adopted one.
func finishSent[S any](ctx context.Context, a ActionContext, id, effect string, item *string, command string) (res Result[S], err error) {
	if a.sends == nil {
		return res, connect.NewError(connect.CodeFailedPrecondition, "a tracked send needs its Action's delivery context")
	}
	if err := a.sends.begin(id); err != nil {
		return res, err
	}
	defer func() {
		_, decided := decision.Of(err)
		if decided {
			a.sends.finish(id, nil)
		} else {
			a.sends.finish(id, err)
		}
	}()
	g := a.sends.grant
	send := v.EffectSend_builder{Position: a.position, ProcessingId: a.processingID, Name: effect}.Build()
	if item != nil {
		send.SetItem([]byte(*item))
	}
	record, err := readEffect(ctx, g.cell, send)
	if err != nil {
		return res, err
	}
	if record == nil {
		return res, cellatomic.SendLost()
	}
	saved := record.GetSend()
	slog.WarnContext(ctx, "urdr: a send goes on with the request to another application that an earlier run began for the effect", "action", g.subscriber, "effect", a.names.both(effect), "command", command, "destination", saved.GetDestination(), "began", saved.GetResend().GetOperation(), "position", a.position)
	d, err := g.finish(ctx, saved)
	if err != nil {
		return res, otherDestination{err}
	}
	res = Result[S]{Type: d.GetStreamType(), ID: d.GetStreamId(), IDs: []string{d.GetStreamId()}, Versions: d.GetVersions(), Decision: d, Adopted: true}
	if len(res.Versions) > 0 {
		res.Version = res.Versions[0]
	}
	if d.GetOutcome() == v.Decision_OUTCOME_REJECTED {
		// The destination alone knows the reason.
		return res, decision.Recorded(connect.Errorf(connect.CodeFailedPrecondition, "the destination %q rejected %s", saved.GetDestination(), d.GetOperation()), d)
	}
	return res, nil
}

// effectSource tells the Cell for how long an outcome can be asked for.
func (a ActionContext) effectSource() *v.EffectSource {
	return v.EffectSource_builder{Position: a.position, ProcessingId: a.processingID}.Build()
}

// sentBefore returns the outcome of an effect for a command that cannot run,
// since it names no usable streams. Without one, it returns why.
func (c *Command[S, C]) sentBefore(ctx context.Context, cmd C, key string, effect *v.EffectSource, invalid error) (Result[S], error) {
	// No request has this hash, so an outcome is always that of another one.
	run := attempt{key: key, effect: effect, hash: []byte("no usable streams")}
	for _, ref := range c.streams(cmd) {
		// The Cell wants names, but finds the outcome by the effect.
		run.refs = append(run.refs, store.StreamRef{Type: ref.Type, ID: fmt.Sprint(len(run.refs))})
	}
	var err error
	if run.id, err = c.app.identity(ctx); err != nil {
		return Result[S]{}, undecided(err)
	}
	out, err := c.find(ctx, run)
	if err != nil {
		return Result[S]{}, undecided(err)
	}
	if out == nil {
		return Result[S]{}, invalid
	}
	var empty S
	return c.remoteResult(ctx, run, out, empty, 0, new(commandTrace))
}

// settled splits the error of a command that urdr sent into its recorded
// rejection and what is to be tried again.
func settled[R any](res R, err error) (R, *connect.Error, error) {
	if ce := new(connect.Error); decision.Rejected(err) && errors.As(err, &ce) {
		return res, ce, nil
	}
	return res, nil, err
}

// SendAccepted is Send for a handler that expects the command to be accepted.
// It returns a rejection as an error that carries the *connect.Error. The
// rejection is recorded, so a retry gets it again: the event waits for an
// operator, or an optional handler skips it (WithOptionalProcessing). Use Send
// to act on a rejection. A corrected request gets the earlier rejection too, and
// the error then names the command that was rejected. Give the send a new effect
// name to have it decided.
func (c *Command[S, C]) SendAccepted(ctx context.Context, a ActionContext, effect string, cmd C) error {
	res, rejected, err := c.Send(ctx, a, effect, cmd)
	if rejected != nil && res.Adopted {
		return Skip(fmt.Errorf("urdr: %s did not run, because %s was rejected for the effect %q before (use a new effect name to have it decided again): %w", c.name, res.Decision.GetOperation(), effect, rejected))
	}
	return accepted(c.name, rejected, err)
}

// accepted returns the rejection of the named command as a Skip error.
func accepted(name string, rejected *connect.Error, err error) error {
	if err != nil {
		return err
	}
	if rejected != nil {
		return Skip(fmt.Errorf("urdr: %s was rejected: %w", name, rejected))
	}
	return nil
}
