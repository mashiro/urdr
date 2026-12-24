package urdr

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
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

// Load loads external read-only input once before deciding a command.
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
	fold         func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, bool, error)
	kept         []keptStream
	load         func(ctx context.Context, cmd C) (any, error)
	decide       func(ctx context.Context, state S, cmd C, in any) ([][]store.NewEvent, S, error)
	buildUniques func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent) ([]store.UniqueOp, error)
	snapshot     func(refs []store.StreamRef, before, after []uint64, state S) []store.SnapshotWrite
}

type keptStream interface {
	seed(id string)
	snapshotStateVersion() string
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
		fold: func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (S, []uint64, bool, error) {
			state, version, cached, err := stream.foldAt(ctx, refs[0].ID, at(upTo, 0))
			return state, []uint64{version}, cached, err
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
		snapshot: func(refs []store.StreamRef, before, after []uint64, state S) []store.SnapshotWrite {
			return stream.snapshot(refs[0], before[0], after[0], state)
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
	ok := c.app.engine.Register(c.name, func(ctx context.Context, s store.Scheduled) (context.Context, error) {
		ctx, links := continuing(ctx, s.TraceContext)
		ctx, span := c.app.telemetry.tracer.Start(ctx, "urdr.scheduled "+c.name, trace.WithLinks(links...),
			trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("urdr.command", c.name)))
		defer span.End()
		m := msg.New().Interface().(C)
		if err := proto.Unmarshal(s.Data, m); err != nil {
			fail(span, err)
			return ctx, engine.Failure(err)
		}
		err := c.sameTargets(s, m)
		if err != nil {
			fail(span, err)
			return ctx, err
		}
		_, err = c.execute(withOrigin(ctx, s.Origin), m, s.Key, true)
		if err != nil && !decision.Final(err) {
			fail(span, err)
		}
		return ctx, err
	})
	if !ok {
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
	return c.execute(ctx, cmd, key, false)
}

func appKey(id string) string { return "app/" + id }

// requestHash binds an idempotency key to the payload independently of
// the command ID, which may be assigned by the caller or a reaction.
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

func (c *Command[S, C]) execute(ctx context.Context, cmd C, key string, authorizeOnce bool) (_ Result[S], err error) {
	refs, err := c.named(cmd, key)
	if err != nil {
		return Result[S]{}, err
	}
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
	if len(refs) == 2 && refs[0] == refs[1] {
		return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0])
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
	requestHash, err := c.requestHash(cmd, key)
	if err != nil {
		return Result[S]{}, err
	}

	run, err := c.begin(ctx, cmd, refs, key, requestHash)
	if err != nil {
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

// Send runs the command on behalf of a reaction, once however often the
// reaction runs. rejected is the command's own refusal, for the reaction to act
// on: ignoring it loses it. Return err for urdr to retry the reaction. It is
// any error without a recorded decision (DecisionOf), so also the conflict of
// a Unique claim, a failed Load or a deleted stream.
//
// The command id is derived from the event and from how many commands the
// reaction issued before, so issue them in the same order each time, and add
// new ones after the others.
func (c *Command[S, C]) Send(ctx context.Context, cause Cause, cmd C) (res Result[S], rejected *connect.Error, err error) {
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Send"); err != nil {
		return Result[S]{}, nil, err
	}
	if err := unprepared(cmd); err != nil {
		return Result[S]{}, nil, err
	}
	ctx = withOrigin(rc.work.in(ctx), rc.origin)
	key := rc.nextKey()
	if rc.effects == nil {
		res, err = c.execute(ctx, cmd, key, true)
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

// settled splits the error of a command that urdr sent into its recorded
// rejection and what is to be tried again.
func settled[R any](res R, err error) (R, *connect.Error, error) {
	if ce := new(connect.Error); decision.Rejected(err) && errors.As(err, &ce) {
		return res, ce, nil
	}
	return res, nil, err
}

// SendDelivery executes the command on behalf of an observer delivery
// (Observe, ObserveTo, or ObserveBatch) under a deterministic command ID
// derived from the event's durable position, observer reactor, command name,
// and effect. It works across FoundationDB cells, cluster servers, and
// PostgreSQL stores, separating recorded rejections (rejected) from every
// other error (err), as Send does. Return err from the observer to retry;
// handle rejected with a business transition or compensating command.
func (c *Command[S, C]) SendDelivery(ctx context.Context, d EventDelivery, effect string, cmd C) (res Result[S], rejected *connect.Error, err error) {
	if d == nil || effect == "" || utf8.RuneCountInString(effect) > 200 || !cmd.ProtoReflect().IsValid() {
		return Result[S]{}, nil, connect.NewError(connect.CodeInvalidArgument, "delivery send needs a delivery, command, and effect name of 1-200 characters")
	}
	if err := unprepared(cmd); err != nil {
		return Result[S]{}, nil, err
	}
	pos, reactor, stream, version, origin := d.deliveryMeta()
	ctx = d.deliveryWork().in(ctx)
	if pos == "" {
		return Result[S]{}, nil, connect.NewError(connect.CodeFailedPrecondition, "delivery send needs the triggering event's durable position")
	}
	eventKey := idempotency.Key(pos, reactor, stream.Type, version, effect)
	key := "delivery/" + idempotency.Key(eventKey, reactor, c.name, 0, "command")
	o := originFrom(ctx)
	if o.CausedBy == "" {
		o.CausedBy = origin.CausedBy
	}
	if o.CorrelationID == "" {
		o.CorrelationID = origin.CorrelationID
	}
	if o.Actor == "" {
		o.Actor = origin.Actor
	}
	res, err = c.execute(withOrigin(ctx, o), cmd, key, false)
	if cellatomic.IDReused(err) {
		return Result[S]{}, nil, connect.Errorf(connect.CodeFailedPrecondition, "delivery effect %q on %q changed its request", effect, c.name).WithCause(err)
	}
	return settled(res, err)
}

// SendAccepted is Send for a reaction that expects the command to be accepted.
// A rejection is recorded under the id the reaction gives the command, so
// sending again gets it again: SendAccepted returns it as a Skip error, which
// still carries the *connect.Error, and the reactor gives up on the event. Use
// Send to act on a rejection instead.
func (c *Command[S, C]) SendAccepted(ctx context.Context, cause Cause, cmd C) error {
	_, rejected, err := c.Send(ctx, cause, cmd)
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

// ScheduleAt schedules cmd to run at the time at, from outside a reactor. id is
// the command id it runs under, and holds one schedule until the command has
// run or Unschedule cancels it. Scheduling the same command for the same time
// again does nothing, so a retry is safe if it passes the same time. Anything
// else under id is AlreadyExists: Unschedule it first to change it. A reactor's
// Schedule, by contrast, replaces the timer.
//
// Once a command has run under id, a different one can be scheduled, but does
// nothing when it is due. The schedule ends when the command was accepted or
// its rejection recorded, or when it can never run because its stream was
// deleted or its id taken. After any other error, such as the conflict of a
// Unique claim, it is tried again later. So is a command that would now run on
// other streams than when it was scheduled, because its target rules
// (WithTargetRules) changed or, without a name for them, the streams that they
// choose: it stays until a process with its rules runs it, or Unschedule
// removes it. A command that names no stream id and has no WithNewID is
// InvalidArgument at once.
func (c *Command[S, C]) ScheduleAt(ctx context.Context, id string, at time.Time, cmd C) error {
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a scheduled command needs an id")
	}
	if err := unprepared(cmd); err != nil {
		return err
	}
	refs, err := c.named(cmd, appKey(id))
	if err != nil {
		return err
	}
	if err := c.authorized(deciding(ctx, refs), cmd); err != nil {
		return err
	}
	// Deterministic, to recognize the same command scheduled again.
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(cmd)
	if err != nil {
		return engine.Failure(err)
	}
	sc := store.Scheduled{
		Key: appKey(id), Command: c.name, Data: data, TargetRules: c.targets(refs), Due: at, TraceContext: traceparent(ctx), Origin: originFrom(ctx),
	}

	err = undecided(cellstate.Schedule(ctx, c.app.stateIn(ctx), sc))
	if errors.Is(err, store.ErrScheduled) {
		return connect.Errorf(connect.CodeAlreadyExists, "another command or time is scheduled under the id %q", id)
	}
	return err
}

// targets describes how a scheduled command chose its streams. Without a name
// for its rules, it is the streams that they chose.
func (c *Command[S, C]) targets(refs []store.StreamRef) string {
	if !c.unnamedRules {
		return c.rules
	}
	var chosen []byte
	for _, ref := range refs {
		chosen = fmt.Appendf(chosen, "%q/%q\n", ref.Type, ref.ID)
	}
	digest := sha256.Sum256(chosen)
	return fmt.Sprintf("%s streams %x", c.rules, digest[:16])
}

// sameTargets refuses a scheduled command that would now run on other streams.
func (c *Command[S, C]) sameTargets(s store.Scheduled, cmd C) error {
	now := c.rules
	if c.unnamedRules {
		refs, err := c.named(cmd, s.Key)
		if err != nil {
			return err
		}
		now = c.targets(refs)
	}
	if s.TargetRules != now {
		return refusal(connect.CodeFailedPrecondition, ReasonTargetRulesChanged, "the command was scheduled for the target rules %q and this process has %q", s.TargetRules, now)
	}
	return nil
}

// Unschedule cancels a command scheduled via ScheduleAt. It returns nil when
// none is, also because it has run already.
func (c *Command[S, C]) Unschedule(ctx context.Context, id string) error {
	err := undecided(cellstate.Cancel(ctx, c.app.stateIn(ctx), store.Scheduled{Key: appKey(id)}))
	if errors.Is(err, store.ErrNotScheduled) {
		return nil
	}
	return err
}

// Schedule sets the reactor's timer named id to send cmd at the time at,
// replacing what the timer was set to. A timer belongs to its reactor and to
// this command, so another command's timer of the same id is another timer. It
// is set once the reaction returns without an error. A command that names no
// stream id and has no WithNewID is InvalidArgument at once.
func (c *Command[S, C]) Schedule(ctx context.Context, cause Cause, id string, at time.Time, cmd C) error {
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Schedule"); err != nil {
		return err
	}
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a timer needs an id")
	}
	if err := unprepared(cmd); err != nil {
		return err
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	key := rc.nextKey()
	refs, err := c.named(cmd, key)
	if err != nil {
		return err
	}
	rc.changeTimer(c.name, id, &store.Scheduled{
		Key: key, Command: c.name, Data: data, TargetRules: c.targets(refs), Due: at, TraceContext: traceparent(ctx), Origin: rc.origin,
	})
	return nil
}

// Cancel cancels the timer that Schedule set under id on the same reactor and
// command. It does nothing when there is none.
func (c *Command[S, C]) Cancel(ctx context.Context, cause Cause, id string) error {
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Cancel"); err != nil {
		return err
	}
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a timer needs an id")
	}
	rc.changeTimer(c.name, id, nil)
	return nil
}
