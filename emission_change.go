package urdr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/attribute"
	"google.golang.org/protobuf/reflect/protoreflect"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// EmissionChange is an operation that makes the emission contract of the Cell
// follow this release. Complete or AbortEmissionChange ends it.
type EmissionChange struct {
	app   *App
	epoch string
	op    *v.EmissionOperation
}

// EmissionChangeOption configures BeginEmissionChange.
type EmissionChangeOption func(*emissionChangeConfig)

type emissionChangeConfig struct {
	request *v.BeginEmissionChangeRequest
	// groups are the ones of this release that the operation starts.
	groups []*reactor
}

// WithEndedProcessing ends the obligation of a View or an Action to handle the
// events of a stream type (WithRequiredProcessing). processingID is the one of
// On, and empty for a View. Taking the handler out of the code does not end it,
// so that nobody drops the work by mistake.
func WithEndedProcessing(subscriber, processingID, streamType string) EmissionChangeOption {
	return func(c *emissionChangeConfig) {
		c.request.SetEnded(append(c.request.GetEnded(), v.EndedProcessing_builder{Subscriber: subscriber, ProcessingId: processingID, StreamType: streamType}.Build()))
	}
}

// WithReplace gives a View or an Action, which another release has started
// under the same name, to this release. The group keeps its position and its
// parked streams, and the handlers keep their work by processing ID. A handler
// or an event case that the new group leaves out has to be ended with
// WithEndedProcessing, unless it is required: then its events stay closed until
// a release has the handler again. A tracked View changes by a new generation
// instead. It panics when group is neither a View nor an Action.
func WithReplace(group Follower) EmissionChangeOption {
	r := changedGroup("WithReplace", group)
	return func(c *emissionChangeConfig) { c.change(r) }
}

// WithSplit is WithReplace for an Action some of whose handlers move to other
// Actions of this release. The names of these must be new. Every one of them
// goes on where the first one is, and handles the parked streams too. An Action
// that keeps the order of a shard (WithMaxParked(0)) cannot split.
func WithSplit(from *Action, into ...*Action) EmissionChangeOption {
	r := changedGroup("WithSplit", from)
	if len(into) == 0 {
		panic(fmt.Sprintf("urdr: WithSplit(%q) needs the Actions that split off", r.name))
	}
	to := make([]*reactor, len(into))
	for i, g := range into {
		to[i] = changedGroup("WithSplit", g)
	}
	return func(c *emissionChangeConfig) { c.change(r, to...) }
}

func changedGroup(option string, f Follower) *reactor {
	var r *reactor
	switch g := f.(type) {
	case *Action:
		if g != nil {
			r = g.r
		}
	case *View:
		if g != nil {
			r = g.r
		}
	}
	if r == nil {
		panic(fmt.Sprintf("urdr: %s needs a View or an Action of this App", option))
	}
	return r
}

func (c *emissionChangeConfig) change(r *reactor, split ...*reactor) {
	g := v.GroupChange_builder{Subscriber: r.name, Contract: r.contract}.Build()
	for _, to := range split {
		g.SetSplit(append(g.GetSplit(), v.NewGroup_builder{Subscriber: to.name, Contract: to.contract}.Build()))
	}
	c.request.SetGroups(append(c.request.GetGroups(), g))
	c.groups = append(append(c.groups, r), split...)
}

// BeginEmissionChange starts the change of the emission contract to what this
// App registers: another version of Upcast or of ClaimUnique, required
// processing for a stream type that has events, the end of an obligation, or
// another owner of a View or an Action (WithReplace, WithSplit). Commands that
// store the events that the change affects fail with Unavailable until Complete
// or AbortEmissionChange. All other events stay open.
//
// operationID names the change for good. Calling again with it, from any
// process of the release, returns the same operation, also when it has ended.
// The Cell runs one operation at a time.
func (a *App) BeginEmissionChange(ctx context.Context, operationID string, opts ...EmissionChangeOption) (_ *EmissionChange, err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.emission_change", attribute.String("urdr.operation", operationID))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	c := emissionChangeConfig{request: v.BeginEmissionChangeRequest_builder{OperationId: operationID, Actor: ActorFrom(ctx)}.Build()}
	for _, opt := range opts {
		opt(&c)
	}
	for _, r := range c.groups {
		if r.app != a {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "%q belongs to another App than the one that changes it", r.name)
		}
	}
	if err := a.prepare(ctx, c.groups...); err != nil {
		return nil, err
	}
	declared, err := a.declared()
	if err != nil {
		return nil, err
	}
	current, err := a.cell.ReadEmission(ctx, &v.ReadEmissionRequest{})
	if err != nil {
		return nil, err
	}
	c.request.SetSourceEpoch(current.GetSourceEpoch())
	c.request.SetDeclared(declared)
	out, err := a.cell.BeginEmissionChange(ctx, c.request)
	if err != nil {
		return nil, err
	}
	return &EmissionChange{app: a, epoch: current.GetSourceEpoch(), op: out.GetOperation()}, nil
}

// Complete rebuilds the unique claims that the change affects from the stored
// events, waits until the required processing under the former contract has
// handled everything before the change, and then activates the new contract. A
// stream that it parked for a later event can make it wait too. It returns nil
// at once when the operation was activated before.
//
// It hands each group of WithReplace and WithSplit over once the former owner
// has no failed event left that only it can handle, and no effect without a
// known outcome (RemoteCommand.Send). Its workers get no more events then. Complete
// waits for those that are still busy, for at most the time of one grant after
// they stop, and makes what they do later fail. The group stands still in
// between, also when ctx ends.
//
// Keep the workers of the former release running until it returns. A handler
// among them that stores events which the change has closed cannot finish, and
// neither can the change: abort it. Complete logs what it waits for. When ctx
// ends first, or the server ends the call for its own deadline, the events stay
// closed: call Complete again, or AbortEmissionChange. The error is
// DeadlineExceeded or Canceled then, matches the one of the context, and says
// what the Cell answered last.
// Complete aborts the operation when the stored events do not allow it: it
// returns AlreadyExists when two streams claim one value under the new rules,
// and FailedPrecondition when this release cannot read an event that may have
// claims, or when another group has taken a name or processing ID meanwhile.
func (c *EmissionChange) Complete(ctx context.Context) (err error) {
	ctx, end := c.app.telemetry.start(ctx, "urdr.emission_complete", attribute.String("urdr.operation", c.op.GetId()))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	var wait changeWait
	for attempt := 1; ; attempt++ {
		switch c.op.GetStage() {
		case v.EmissionOperation_STAGE_ACTIVATED:
			_, err := c.app.readEmission(ctx, c.app.emitted.latest.Load())
			return err
		case v.EmissionOperation_STAGE_ABORTED:
			return connect.Errorf(connect.CodeFailedPrecondition, "the change %q of the emission contract was aborted: use another operation ID", c.op.GetId())
		case v.EmissionOperation_STAGE_UNSPECIFIED, v.EmissionOperation_STAGE_CLOSING, v.EmissionOperation_STAGE_CLOSED,
			v.EmissionOperation_STAGE_FREEZING, v.EmissionOperation_STAGE_FROZEN:
		}
		err := c.advance(ctx)
		if err == nil {
			attempt, wait = 0, changeWait{logged: wait.logged}
			continue
		}
		if ended := contextEnd(ctx, err); ended != nil {
			return wait.end(ended, false)
		}
		switch code := connect.CodeOf(err); {
		case code == connect.CodeAlreadyExists || errors.As(err, new(unreadable)) || emission.IsBlocked(err):
			if abortErr := c.app.AbortEmissionChange(ctx, c.op.GetId()); abortErr != nil {
				return fmt.Errorf("%w (and aborting the change: %w)", err, abortErr)
			}
			return err
		case emission.IsChanged(err) || code != connect.CodeAborted && code != connect.CodeUnavailable && !emission.IsDraining(err):
			return err
		}
		wait.observe(ctx, c.app, "a change of the emission contract waits for the processing before it", c.op.GetId(), c.waitsFor(), err)
		if !remoteRetry(ctx, attempt) {
			return wait.end(ctx.Err(), true)
		}
		if err := c.reload(ctx); err != nil {
			if ended := contextEnd(ctx, err); ended != nil {
				return wait.end(ended, true)
			}
			if connect.CodeOf(err) != connect.CodeUnavailable {
				return err
			}
		}
	}
}

// changeWait is why the last step of a change has to be tried again. When it
// waits for a former owner, that one can wait for the change in turn.
type changeWait struct {
	// last is the last answer of the Cell, at the time since.
	last  error
	since time.Time
	// failure is what holds back the processing of last.
	failure         string
	checked, logged time.Time
}

// observe keeps the answer. If the operation waits for the subscribers, it looks
// for the failure that holds them back, and logs what when that is new and from
// time to time.
func (w *changeWait) observe(ctx context.Context, app *App, what, operation string, subscribers []string, err error) {
	now := time.Now()
	w.last, w.since = err, now
	if !emission.IsDraining(err) {
		w.failure, w.checked = "", time.Time{}
		return
	}
	if now.Sub(w.checked) < time.Second {
		return
	}
	w.checked = now
	failure := ""
	for _, name := range subscribers {
		out, err := app.cell.ReadFailure(ctx, v.ReadFailureRequest_builder{Subscriber: name}.Build())
		if err != nil {
			return
		}
		if f := out.GetFailure(); f.GetError() != "" {
			failure = fmt.Sprintf("%q fails at %s-%s version %d: %s", name, f.GetStreamType(), f.GetStreamId(), f.GetVersion(), f.GetError())
			break
		}
	}
	if failure != w.failure || now.Sub(w.logged) >= 30*time.Second {
		w.logged = now
		slog.WarnContext(ctx, "urdr: "+what, "operation", operation, "err", err, "failure", failure)
	}
	w.failure = failure
}

// waitsFor names the subscribers that have to finish something before the change.
func (c *EmissionChange) waitsFor() []string {
	names := slices.Clone(c.op.GetDraining())
	for _, g := range c.op.GetGroups() {
		if name := g.GetChange().GetSubscriber(); !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// contextEnd returns the error of the context that ended a call, and nil if err is an
// answer. The server can count the same deadline and end the call before the
// context of the caller ends.
func contextEnd(ctx context.Context, err error) error {
	code := connect.CodeOf(err)
	switch {
	case code == connect.CodeDeadlineExceeded || errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case code == connect.CodeCanceled || errors.Is(err, context.Canceled):
		return context.Canceled
	case code == connect.CodeUnknown || code == connect.CodeUnavailable && !emission.IsClosed(err) && !emission.IsRefused(err):
		return ctx.Err()
	}
	return nil
}

// end returns the error of a context that ended, with what the change waited
// for. Unless the Cell has just answered, that may be over by now.
func (w *changeWait) end(ctxErr error, answered bool) error {
	code := connect.CodeCanceled
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		code = connect.CodeDeadlineExceeded
	}
	why := ctxErr.Error()
	if w.last != nil {
		if !answered {
			why += fmt.Sprintf(": the Cell did not answer the last call: its answer %v before was", time.Since(w.since).Round(time.Millisecond))
		}
		why += ": " + w.last.Error()
		if w.failure != "" {
			why += ": " + w.failure
		}
	}
	return connect.NewError(code, why).WithCause(errors.Join(ctxErr, w.last))
}

// advance does the next step of the operation.
func (c *EmissionChange) advance(ctx context.Context) error {
	if !c.op.GetRebuilt() {
		page, err := c.claims(ctx)
		if err != nil {
			return err
		}
		out, err := c.app.cell.RebuildClaims(ctx, page)
		if err == nil {
			c.op = out.GetOperation()
		}
		return err
	}
	handover := len(c.op.GetGroups()) > 0
	if handover && c.op.GetStage() != v.EmissionOperation_STAGE_FROZEN {
		out, err := c.app.cell.FreezeGroups(ctx, v.FreezeGroupsRequest_builder{Stage: c.stage(ctx)}.Build())
		if err == nil {
			c.op = out.GetOperation()
		}
		return err
	}
	if handover && !c.op.GetMoved() {
		out, err := c.app.cell.MoveGroups(ctx, v.MoveGroupsRequest_builder{Stage: c.stage(ctx), Cursor: c.op.GetMoveCursor()}.Build())
		if err == nil {
			c.op = out.GetOperation()
		}
		return err
	}
	out, err := c.app.cell.ActivateEmission(ctx, v.ActivateEmissionRequest_builder{Stage: c.stage(ctx)}.Build())
	if err == nil {
		c.op = out.GetOperation()
	}
	return err
}

func (c *EmissionChange) stage(ctx context.Context) *v.EmissionStage {
	return v.EmissionStage_builder{SourceEpoch: c.epoch, OperationId: c.op.GetId(), Number: c.op.GetNumber(), Actor: ActorFrom(ctx)}.Build()
}

// reload finds out what another process did, or a call whose answer got lost.
func (c *EmissionChange) reload(ctx context.Context) error {
	op, _, err := c.app.emissionOperation(ctx, c.op.GetId())
	if err == nil {
		c.op = op
	}
	return err
}

func (a *App) emissionOperation(ctx context.Context, id string) (*v.EmissionOperation, string, error) {
	out, err := a.cell.ReadEmission(ctx, v.ReadEmissionRequest_builder{OperationId: id}.Build())
	if err != nil {
		return nil, "", err
	}
	if !out.HasOperation() {
		return nil, "", connect.Errorf(connect.CodeNotFound, "there is no change %q of the emission contract", id)
	}
	return out.GetOperation(), out.GetSourceEpoch(), nil
}

// AbortEmissionChange ends an operation without its change and opens the events
// again under the former contract. Any release can call it. It returns nil when
// the operation was aborted before, and FailedPrecondition once it is active.
func (a *App) AbortEmissionChange(ctx context.Context, operationID string) (err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.emission_abort", attribute.String("urdr.operation", operationID))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	op, epoch, err := a.emissionOperation(ctx, operationID)
	if err != nil {
		return err
	}
	c := &EmissionChange{app: a, epoch: epoch, op: op}
	if _, err := a.cell.AbortEmission(ctx, v.AbortEmissionRequest_builder{Stage: c.stage(ctx)}.Build()); err != nil {
		return err
	}
	_, err = a.readEmission(ctx, a.emitted.latest.Load())
	return err
}

// claimCursor is where the rebuild goes on. The events are closed meanwhile, so
// that a stream has the same claims each time.
type claimCursor struct {
	// Type and After are the last stream that is done.
	Type  string `json:"type,omitempty"`
	After string `json:"after,omitempty"`
	// Stream is the next one if the page ended in it, and Skip counts its claims
	// that are done. It can be deleted before the next page.
	Stream string `json:"stream,omitempty"`
	Skip   int    `json:"skip,omitempty"`
}

// unreadable is the error of a stored event that this release cannot read. No
// further attempt can rebuild its claims.
type unreadable struct{ error }

func (e unreadable) Unwrap() error { return e.error }

// claimPage keeps a page of the rebuild within one transaction.
const claimPage = cellatomic.MaxClaims

// claims reads the stored events of the next streams and returns the values
// that they hold under this App's rules.
func (c *EmissionChange) claims(ctx context.Context) (*v.RebuildClaimsRequest, error) {
	var at claimCursor
	if s := c.op.GetRebuildCursor(); s != "" {
		if err := json.Unmarshal([]byte(s), &at); err != nil {
			return nil, connect.NewError(connect.CodeDataLoss, "the cursor of the claims is damaged").WithCause(err)
		}
	}
	req := v.RebuildClaimsRequest_builder{Stage: c.stage(ctx), Cursor: c.op.GetRebuildCursor()}.Build()
	left, streams := claimPage, 0
	next := func() (*v.RebuildClaimsRequest, error) {
		data, err := json.Marshal(at)
		req.SetNextCursor(string(data))
		return req, err
	}
	for _, typ := range c.op.GetClaimingTypes() {
		if typ < at.Type {
			continue
		}
		if typ != at.Type {
			at = claimCursor{Type: typ}
		}
		held := c.app.claims[typ]
		if held == nil {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "this App does not register the stream type %q, whose claims the change rebuilds", typ)
		}
		for {
			page, err := c.app.cell.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: typ, AfterId: at.After, Limit: claimPage}.Build())
			if err != nil {
				return nil, err
			}
			for _, s := range page.GetStreams() {
				values, err := held(ctx, s.GetStreamId(), c.op.GetNamespaces())
				if err != nil {
					return nil, err
				}
				if s.GetStreamId() != at.Stream {
					at.Stream, at.Skip = "", 0
				}
				values = values[min(at.Skip, len(values)):]
				if len(values) > left {
					addClaims(req, typ, s.GetStreamId(), values[:left])
					at.Stream, at.Skip = s.GetStreamId(), at.Skip+left
					return next()
				}
				addClaims(req, typ, s.GetStreamId(), values)
				left -= len(values)
				at = claimCursor{Type: typ, After: s.GetStreamId()}
				// Streams without a claim take time to read as well.
				if streams++; left == 0 || streams == claimPage {
					return next()
				}
			}
			if page.GetNextId() == "" {
				break
			}
			at.After = page.GetNextId()
		}
	}
	req.SetDone(true)
	return req, nil
}

// addClaims adds values, which are sorted by namespace, of one stream.
func addClaims(req *v.RebuildClaimsRequest, typ, id string, values []cellatomic.Key) {
	for len(values) > 0 {
		ns := values[0].Namespace
		claim := v.StreamClaims_builder{StreamType: typ, StreamId: id, Namespace: ns}.Build()
		for len(values) > 0 && values[0].Namespace == ns {
			claim.SetValues(append(claim.GetValues(), values[0].Value))
			values = values[1:]
		}
		req.SetClaims(append(req.GetClaims(), claim))
	}
}

// held returns what a stream has claimed in the namespaces after all of its
// events, in a fixed order.
func (s *Stream[S, E]) held(ctx context.Context, id string, namespaces []string) ([]cellatomic.Key, error) {
	ref := s.ref(id)
	held := map[cellatomic.Key]bool{}
	for after := uint64(0); ; {
		page, err := s.app.cell.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: s.typ, StreamId: id, AfterVersion: after, Limit: 256}.Build())
		if err != nil {
			return nil, err
		}
		for _, rec := range page.GetRecords() {
			after = rec.GetVersion()
			name, data := rec.GetEvent().GetEventCase(), rec.GetEvent().GetData()
			field := s.oneof.Fields().ByName(protoreflect.Name(name))
			if field == nil || !cellatomic.HoldsOnly(data, field.Number()) {
				return nil, unreadable{connect.Errorf(connect.CodeFailedPrecondition, "this release does not know the event %q of %s version %d, which may claim unique values", name, ref, after)}
			}
			ops, err := s.uniqueOps(ref, after, []store.NewEvent{{Case: name, Data: data}})
			if err != nil {
				return nil, unreadable{connect.Errorf(connect.CodeFailedPrecondition, "the claims of %s version %d: %v", ref, after, err)}
			}
			for _, op := range ops {
				if !slices.Contains(namespaces, op.Namespace) {
					continue
				}
				if op.ReleaseAll {
					maps.DeleteFunc(held, func(k cellatomic.Key, _ bool) bool { return k.Namespace == op.Namespace })
				}
				for _, value := range op.Release {
					delete(held, cellatomic.Key{Namespace: op.Namespace, Value: value})
				}
				for _, value := range op.Claim {
					held[cellatomic.Key{Namespace: op.Namespace, Value: value}] = true
				}
			}
		}
		if !page.GetMore() || len(page.GetRecords()) == 0 {
			break
		}
	}
	return slices.SortedFunc(maps.Keys(held), cellatomic.Key.Compare), nil
}
