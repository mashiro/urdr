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

	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/idempotency"
	"github.com/mashiro/urdr/store"
)

// Decide decides events from the stream's state and command.
type Decide[S State[S, E], E, C proto.Message] func(state S, ctx context.Context, cmd C) ([]E, error)

// Load loads external read-only input once before deciding a command.
type Load[C proto.Message, I any] func(ctx context.Context, cmd C) (I, error)

// DecideWith is Decide receiving external input I loaded by Load.
type DecideWith[S State[S, E], E, C proto.Message, I any] func(state S, ctx context.Context, cmd C, in I) ([]E, error)

// Command runs command message C against streams with combined state S.
type Command[S any, C proto.Message] struct {
	app          *App
	name         string
	commandID    func(C) string
	setCommandID func(C, string)
	authorize    func(context.Context, C) *connect.Error
	newID        func() string
	expected     func(C) uint64
	streams      func(C) []store.StreamRef
	fold         func(ctx context.Context, db store.Store, refs []store.StreamRef, upTo []uint64, fresh bool) (S, []uint64, bool, error)
	kept         []keptStream
	load         func(ctx context.Context, cmd C) (any, error)
	decide       func(ctx context.Context, state S, cmd C, in any) ([][]store.NewEvent, S, error)
	buildUniques func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent) ([]store.UniqueOp, error)
	snapshot     func(refs []store.StreamRef, before, after []uint64, state S) []store.SnapshotWrite
}

type keptStream interface {
	seed(id string)
	appended(ref store.StreamRef, records []store.Record)
	snapshotStateVersion() string
}

// Result is the outcome of executing a command.
type Result[S any] struct {
	Type     string
	ID       string
	IDs      []string
	Version  uint64
	Versions []uint64
	// Token is the opaque consistency token for every shard written by
	// this command. It is empty when no events were appended.
	Token string
	State S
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
	newID        func() string
	expected     func(C) uint64
}

// WithCommandID configures command deduplication using field. set clears the
// identity on a clone when hashing the immutable payload; generated bindings
// supply both accessors.
func WithCommandID[C proto.Message](field func(C) string, set func(C, string)) CommandOption[C] {
	if field == nil || set == nil {
		panic("urdr: command id needs a getter and setter")
	}
	return func(o *CommandOptions[C]) { o.commandID = field; o.setCommandID = set }
}

// WithAuthorization checks caller permissions before executing the command.
func WithAuthorization[C proto.Message](check func(context.Context, C) *connect.Error) CommandOption[C] {
	if check == nil {
		panic("urdr: WithAuthorization requires a check")
	}
	return func(o *CommandOptions[C]) { o.authorize = check }
}

// WithNewID generates a new stream id when the request leaves it empty.
func WithNewID[C proto.Message](newID func() string) CommandOption[C] {
	return func(o *CommandOptions[C]) { o.newID = newID }
}

// WithExpectedVersion enforces client-supplied optimistic concurrency.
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
	learned := &newStreams{}
	return newCommand(stream.app, opts, []string{stream.typ}, []keptStream{stream},
		func(m C) []store.StreamRef { return []store.StreamRef{stream.ref(id(m))} },
		func(ctx context.Context, db store.Store, refs []store.StreamRef, upTo []uint64, fresh bool) (S, []uint64, bool, error) {
			state, version, cached, err := stream.foldAt(ctx, db, refs[0].ID, at(upTo, 0), fresh, learned)
			return state, []uint64{version}, cached, err
		},
		loader(load),
		func(ctx context.Context, state S, cmd C, in any) ([][]store.NewEvent, S, error) {
			// Without a load function there is no input: its zero value.
			input, _ := in.(I)
			events, err := decide(state, ctx, cmd, input)
			if err != nil {
				return nil, state, err
			}
			out, state, err := apply(stream, state, events)
			return [][]store.NewEvent{out}, state, err
		},
		func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent) ([]store.UniqueOp, error) {
			return stream.uniqueOps(streams[0], versions[0], events[0])
		},
		func(refs []store.StreamRef, before, after []uint64, state S) []store.SnapshotWrite {
			return stream.snapshot(refs[0], before[0], after[0], state)
		},
	)
}

func loader[C proto.Message, I any](load Load[C, I]) func(ctx context.Context, cmd C) (any, error) {
	if load == nil {
		return nil
	}
	return func(ctx context.Context, cmd C) (any, error) {
		in, err := load(ctx, cmd)
		if err != nil {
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
		state = state.Apply(stream.current(e))
	}
	return out, state, nil
}

func newCommand[S any, C proto.Message](
	app *App,
	opts []CommandOption[C],
	types []string,
	kept []keptStream,
	streams func(C) []store.StreamRef,
	fold func(ctx context.Context, db store.Store, refs []store.StreamRef, upTo []uint64, fresh bool) (S, []uint64, bool, error),
	load func(ctx context.Context, cmd C) (any, error),
	decide func(ctx context.Context, state S, cmd C, in any) ([][]store.NewEvent, S, error),
	buildUniques func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent) ([]store.UniqueOp, error),
	snapshot func(refs []store.StreamRef, before, after []uint64, state S) []store.SnapshotWrite,
) *Command[S, C] {
	if len(types) > 1 && app.remote != nil && app.remote.cell == nil {
		app.singleStore("two-stream commands")
	}
	var zero C
	msg := zero.ProtoReflect().Type()
	app.register("binding " + string(msg.Descriptor().FullName()))
	var o CommandOptions[C]
	for _, opt := range opts {
		opt(&o)
	}
	c := &Command[S, C]{
		app:          app,
		name:         string(msg.Descriptor().FullName()),
		newID:        o.newID,
		expected:     o.expected,
		authorize:    o.authorize,
		streams:      streams,
		fold:         fold,
		kept:         kept,
		load:         load,
		decide:       decide,
		buildUniques: buildUniques,
		snapshot:     snapshot,
	}
	if o.commandID != nil {
		c.commandID = o.commandID
		c.setCommandID = o.setCommandID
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
		_, err := c.execute(withOrigin(ctx, s.Origin), m, s.Key, true)
		if err != nil && !engine.IsDecision(connect.CodeOf(err)) {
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

// Respond wraps a Command into a Connect Handler using respond.
func Respond[S any, C, R proto.Message](c *Command[S, C], respond func(Result[S]) R) Handler[C, R] {
	return func(ctx context.Context, req C) (R, error) {
		res, err := c.Execute(ctx, req)
		if err != nil {
			var zero R
			return zero, err
		}
		return respond(res), nil
	}
}

// Execute runs the command and returns its Result.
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

func reactionKey(reactor string, key store.EventKey, n int) string {
	return fmt.Sprintf("reaction/%s/%s/%d", reactor, key.String(), n)
}

// requestHash binds an idempotency key to the payload independently of
// the command ID, which may be assigned by the caller or a reaction.
func (c *Command[S, C]) requestHash(cmd C, key string) ([]byte, error) {
	if key == "" {
		return nil, nil
	}
	payload := proto.Clone(cmd).(C)
	if c.setCommandID != nil {
		c.setCommandID(payload, "")
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(payload)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(data)
	return hash[:], nil
}

// cacheAppended gives each stream its contiguous run of committed events.
func (c *Command[S, C]) cacheAppended(refs []store.StreamRef, records []store.Record) {
	for i, ref := range refs {
		from := slices.IndexFunc(records, func(r store.Record) bool { return r.Stream == ref })
		if from < 0 {
			continue
		}
		to := from + 1
		for to < len(records) && records[to].Stream == ref {
			to++
		}
		c.kept[i].appended(ref, records[from:to])
	}
}

func (c *Command[S, C]) execute(ctx context.Context, cmd C, key string, authorizeOnce bool) (_ Result[S], err error) {
	refs := c.streams(cmd)
	generated := make([]bool, len(refs))
	for i, ref := range refs {
		if ref.ID != "" {
			continue
		}
		if c.newID == nil || (c.app.remote != nil && c.app.remote.cell == nil && key != "") {
			return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names no %s id", ref.Type)
		}
		if c.app.remote != nil && key != "" {
			scope := key
			if i > 0 {
				// A command ID is unique within the first stream only.
				scope = idempotency.Key(key, refs[0].Type, refs[0].ID, 0, c.name)
			}
			refs[i].ID = idempotency.Key(scope, ref.Type, c.name, uint64(i), "stream")
		} else {
			refs[i].ID = c.newID()
		}
		generated[i] = true
		c.kept[i].seed(refs[i].ID)
	}
	ctx, observation := c.app.telemetry.startCommand(ctx, c.name, refs[0])
	defer func() { observation.end(ctx, err) }()
	authorize := func(ctx context.Context) error {
		err := c.authorized(ctx, cmd)
		observation.denied = err != nil
		return err
	}
	if len(refs) == 2 && refs[0] == refs[1] {
		return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0])
	}
	if len(refs) == 2 && observation.span.IsRecording() {
		observation.span.SetAttributes(attribute.String("urdr.stream.other", refs[1].String()))
	}
	if !authorizeOnce {
		if err := authorize(ctx); err != nil {
			return Result[S]{}, err
		}
	}
	meta := store.Metadata{Command: c.name, RunID: newRunID(), Origin: originFrom(ctx)}
	if meta.CorrelationID == "" {
		meta.CorrelationID = meta.RunID
	}
	var expected uint64
	if c.expected != nil {
		expected = c.expected(cmd)
	}
	var in any
	// snapshots is what the last append was to store with its events.
	var snapshots []store.SnapshotWrite
	requestHash, err := c.requestHash(cmd, key)
	if err != nil {
		return Result[S]{}, err
	}
	if c.app.remote != nil {
		if len(refs) > 1 {
			if c.app.remote.cell == nil {
				return Result[S]{}, singleStoreError()
			}
			in, give, err := c.app.engine.TakeTurns(ctx, refs)
			if err != nil {
				return Result[S]{}, err
			}
			defer give()
			ctx = in
		}
		out, err := c.executeRemote(ctx, cmd, refs, key, requestHash, expected, meta, traceparent(ctx), authorizeOnce)
		if err != nil {
			if connect.CodeOf(err) == connect.CodeFailedPrecondition {
				for _, ref := range refs {
					c.app.cache.forget(ref)
				}
			}
			if _, ok := engine.ContextCode(err); ok {
				return out, queryFailure(err)
			}
		}
		return out, err
	}
	e := c.app.engine
	res, err := engine.Execute(ctx, e, engine.Command[S]{
		RequestHash:  requestHash,
		Streams:      refs,
		Expected:     expected,
		StaleDecides: authorizeOnce,
		Name:         c.name,
		Key:          key,
		Generated:    generated,
		TraceContext: traceparent(ctx),
		Metadata:     meta,
		Prepare: func(ctx context.Context) (err error) {
			if authorizeOnce {
				if err := authorize(ctx); err != nil {
					return err
				}
			}
			if c.load == nil {
				return nil
			}
			in, err = c.load(ctx, cmd)
			return err
		},
		Fold: func(ctx context.Context, refs []store.StreamRef, upTo []uint64, fresh bool) (S, []uint64, bool, error) {
			return c.fold(ctx, e.Store, refs, upTo, fresh)
		},
		Appended: func(records []store.Record) {
			c.cacheAppended(refs, records)
		},
		Decide: func(ctx context.Context, state S) ([][]store.NewEvent, S, error) {
			return c.decide(ctx, state, cmd, in)
		},
		BuildUniques: c.buildUniques,
		Snapshots: func(refs []store.StreamRef, before, after []uint64, next S) []store.SnapshotWrite {
			snapshots = c.snapshot(refs, before, after, next)
			return snapshots
		},
	})
	observation.replayed, observation.stale = res.Replayed, res.Stale
	if err != nil {
		return Result[S]{}, err
	}
	recordCommandResult(observation.span, &res, generated)
	// What the process keeps of a stream starts at the snapshot the
	// append stored.
	if !res.Replayed {
		for _, w := range snapshots {
			c.app.cache.snapshotted(w.Stream, w.Snapshot.Version, w.Snapshot.Data)
		}
	}
	return result(res), nil
}

func result[S any](res engine.Result[S]) Result[S] {
	refs := res.Streams
	ids := make([]string, len(refs))
	for i, r := range refs {
		ids[i] = r.ID
	}
	return Result[S]{
		Type:     refs[0].Type,
		ID:       refs[0].ID,
		IDs:      ids,
		Version:  res.Versions[0],
		Versions: res.Versions,
		Token:    res.Token,
		State:    res.State,
	}
}

func (c *Command[S, C]) authorized(ctx context.Context, cmd C) error {
	if c.authorize == nil {
		return nil
	}
	if ce := c.authorize(ctx, cmd); ce != nil {
		return ce
	}
	return nil
}

// Send runs the command on behalf of a reaction under a deterministic
// command id derived from the triggering event.
func (c *Command[S, C]) Send(ctx context.Context, cause Cause, cmd C) (res Result[S], rejected *connect.Error, err error) {
	if c.app.remote != nil && c.app.remote.cell == nil {
		return Result[S]{}, nil, singleStoreError()
	}
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Send"); err != nil {
		return Result[S]{}, nil, err
	}
	if rc.test != nil {
		rc.nextKey()
		return c.sendInTest(withOrigin(ctx, rc.origin), rc.test, cmd)
	}
	res, err = c.execute(withOrigin(ctx, rc.origin), cmd, rc.nextKey(), true)
	if ce := new(connect.Error); errors.As(err, &ce) && engine.IsDecision(ce.Code()) {
		return res, ce, nil
	}
	return res, nil, err
}

// SendDelivery executes the command on behalf of an observer delivery
// (Observe, ObserveTo, or ObserveBatch) under a deterministic command ID
// derived from the event's durable position, observer reactor, command name,
// and effect. It works across FoundationDB cells, cluster servers, and
// PostgreSQL stores, separating business rejections (rejected) from retryable
// delivery or storage errors (err). Return err from the observer to retry;
// handle rejected with a business transition or compensating command.
func (c *Command[S, C]) SendDelivery(ctx context.Context, d EventDelivery, effect string, cmd C) (res Result[S], rejected *connect.Error, err error) {
	if d == nil || effect == "" || utf8.RuneCountInString(effect) > 200 || !cmd.ProtoReflect().IsValid() {
		return Result[S]{}, nil, connect.NewError(connect.CodeInvalidArgument, "delivery send needs a delivery, command, and effect name of 1-200 characters")
	}
	pos, reactor, stream, version, origin := d.deliveryMeta()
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
	if engine.IDReused(err) {
		return Result[S]{}, nil, connect.Errorf(connect.CodeFailedPrecondition, "delivery effect %q on %q changed its request", effect, c.name).WithCause(err)
	}
	if ce := new(connect.Error); errors.As(err, &ce) && engine.IsDecision(ce.Code()) {
		return res, ce, nil
	}
	return res, nil, err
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

func (c *Command[S, C]) sendInTest(ctx context.Context, test *testReaction, cmd C) (res Result[S], rejected *connect.Error, err error) {
	refs := c.streams(cmd)
	for i, ref := range refs {
		if ref.ID == "" && c.newID != nil {
			refs[i].ID = c.newID()
		}
		res.IDs = append(res.IDs, refs[i].ID)
	}
	res.Type, res.ID = refs[0].Type, refs[0].ID
	if err := test.record(c.name, cmd); err != nil {
		return Result[S]{}, nil, err
	}
	for _, ref := range refs {
		if ref.ID == "" {
			return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names no %s id", ref.Type), nil
		}
	}
	if len(refs) == 2 && refs[0] == refs[1] {
		return Result[S]{}, connect.Errorf(connect.CodeInvalidArgument, "the command names %s twice", refs[0]), nil
	}
	if err := c.authorized(ctx, cmd); err != nil {
		if ce := new(connect.Error); errors.As(err, &ce) && engine.IsDecision(ce.Code()) {
			return Result[S]{}, ce, nil
		}
		return Result[S]{}, nil, err
	}
	if rejected := test.rejection(c.name); rejected != nil {
		return Result[S]{}, rejected, nil
	}
	return res, nil, nil
}

// ScheduleAt schedules cmd to run at at under app command id.
func (c *Command[S, C]) ScheduleAt(ctx context.Context, id string, at time.Time, cmd C) error {
	if c.app.remote != nil && c.app.remote.cell == nil {
		return singleStoreError()
	}
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a scheduled command needs an id")
	}
	if err := c.authorized(ctx, cmd); err != nil {
		return err
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return engine.Failure(err)
	}
	sc := store.Scheduled{
		Key: appKey(id), Command: c.name, Data: data, Due: at, TraceContext: traceparent(ctx), Origin: originFrom(ctx),
	}
	if c.app.remote != nil {
		return cellstate.Schedule(ctx, c.app.remote.cell, sc)
	}
	err = c.app.engine.Store.Schedule(ctx, sc)
	if err != nil {
		return engine.Failure(err)
	}
	return nil
}

// Unschedule cancels a command scheduled via ScheduleAt.
func (c *Command[S, C]) Unschedule(ctx context.Context, id string) error {
	if c.app.remote != nil && c.app.remote.cell == nil {
		return singleStoreError()
	}
	if c.app.remote != nil {
		err := cellstate.Cancel(ctx, c.app.remote.cell, store.Scheduled{Key: appKey(id)})
		if errors.Is(err, store.ErrNotScheduled) {
			return nil
		}
		return err
	}
	if err := c.app.engine.Store.Unschedule(ctx, appKey(id)); err != nil {
		return engine.Failure(err)
	}
	return nil
}

// Schedule sets a reactor timer named id to send cmd at at.
func (c *Command[S, C]) Schedule(ctx context.Context, cause Cause, id string, at time.Time, cmd C) error {
	if c.app.remote != nil && c.app.remote.cell == nil {
		return singleStoreError()
	}
	rc := reactionOf(cause)
	if err := outsideSteps(ctx, "Schedule"); err != nil {
		return err
	}
	if id == "" {
		return connect.NewError(connect.CodeInvalidArgument, "a timer needs an id")
	}
	data, err := proto.Marshal(cmd)
	if err != nil {
		return err
	}
	rc.changeTimer(c.name, id, &store.Scheduled{
		Key: rc.nextKey(), Command: c.name, Data: data, Due: at, TraceContext: traceparent(ctx), Origin: rc.origin,
	})
	return nil
}

// Cancel cancels a reactor timer named id.
func (c *Command[S, C]) Cancel(ctx context.Context, cause Cause, id string) error {
	if c.app.remote != nil && c.app.remote.cell == nil {
		return singleStoreError()
	}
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
