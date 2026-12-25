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
	"github.com/mashiro/urdr/internal/operator"
	"github.com/mashiro/urdr/store"
)

// emissionChange is an operation that makes the emission contract of the Cell
// follow this release.
type emissionChange struct {
	app   *App
	epoch string
	op    *v.EmissionOperation
}

// BeginEmissionChange implements operator.App.
func (a appOperator) BeginEmissionChange(ctx context.Context, operationID string, req operator.EmissionRequest) (_ operator.EmissionChange, err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.emission_change", attribute.String("urdr.operation", operationID))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	request := v.BeginEmissionChangeRequest_builder{OperationId: operationID, Actor: ActorFrom(ctx), Ended: req.Ended}.Build()
	// groups are the ones of this release that the operation starts.
	var groups []*reactor
	for _, change := range req.Groups {
		r := change.Group.(*reactor)
		g := v.GroupChange_builder{Subscriber: r.name, Contract: r.contract}.Build()
		groups = append(groups, r)
		for _, into := range change.Into {
			to := into.(*reactor)
			g.SetSplit(append(g.GetSplit(), v.NewGroup_builder{Subscriber: to.name, Contract: to.contract}.Build()))
			groups = append(groups, to)
		}
		request.SetGroups(append(request.GetGroups(), g))
	}
	for _, r := range groups {
		if r.app != a.App {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "%q belongs to another App than the one that changes it", r.name)
		}
	}
	if err := a.prepare(ctx, groups...); err != nil {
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
	request.SetSourceEpoch(current.GetSourceEpoch())
	request.SetDeclared(declared)
	out, err := a.cell.BeginEmissionChange(ctx, request)
	if err != nil {
		return nil, err
	}
	return &emissionChange{app: a.App, epoch: current.GetSourceEpoch(), op: out.GetOperation()}, nil
}

// Complete implements operator.EmissionChange.
func (c *emissionChange) Complete(ctx context.Context) (err error) {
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
			if abortErr := (appOperator{c.app}).AbortEmissionChange(ctx, c.op.GetId()); abortErr != nil {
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
func (c *emissionChange) waitsFor() []string {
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
func (c *emissionChange) advance(ctx context.Context) error {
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

func (c *emissionChange) stage(ctx context.Context) *v.EmissionStage {
	return v.EmissionStage_builder{SourceEpoch: c.epoch, OperationId: c.op.GetId(), Number: c.op.GetNumber(), Actor: ActorFrom(ctx)}.Build()
}

// reload finds out what another process did, or a call whose answer got lost.
func (c *emissionChange) reload(ctx context.Context) error {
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

// AbortEmissionChange implements operator.App.
func (a appOperator) AbortEmissionChange(ctx context.Context, operationID string) (err error) {
	ctx, end := a.telemetry.start(ctx, "urdr.emission_abort", attribute.String("urdr.operation", operationID))
	defer func() {
		err = undecided(err)
		end(err)
	}()
	op, epoch, err := a.emissionOperation(ctx, operationID)
	if err != nil {
		return err
	}
	c := &emissionChange{app: a.App, epoch: epoch, op: op}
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
	// and rows that are done. It can be deleted before the next page.
	Stream string `json:"stream,omitempty"`
	Skip   int    `json:"skip,omitempty"`
}

// unreadable is the error of a stored event that this release cannot read. No
// further attempt can rebuild its claims.
type unreadable struct{ error }

func (e unreadable) Unwrap() error { return e.error }

// holding is what a stream has after all of its events, in a fixed order.
type holding struct {
	claims []cellatomic.Key
	rows   []*v.RowChange
}

func (h holding) size() int { return len(h.claims) + len(h.rows) }

// claimPage keeps a page of the rebuild within one transaction.
type claimPage struct {
	req    *v.RebuildClaimsRequest
	values int
	copies int
}

// add adds what a stream holds after the first skip claims and rows. It returns
// how many are done now, which are not all when the page is full. An empty page
// has room for one at least.
func (p *claimPage) add(typ, id string, h holding, skip int) int {
	done := min(skip, h.size())
	if done < len(h.claims) {
		n := min(len(h.claims)-done, cellatomic.MaxClaims-p.values)
		addClaims(p.req, typ, id, h.claims[done:done+n])
		p.values += n
		if done += n; done < len(h.claims) {
			return done
		}
	}
	for _, row := range h.rows[done-len(h.claims):] {
		values, copies := p.values+len(row.GetIndexes()), p.copies+cellatomic.RowCopies(row)
		if values > cellatomic.MaxClaims || copies > cellatomic.MaxRowCopies {
			break
		}
		p.values, p.copies = values, copies
		p.req.SetRows(append(p.req.GetRows(), v.StreamRow_builder{StreamType: typ, StreamId: id, Row: row}.Build()))
		done++
	}
	return done
}

// claims reads the stored events of the next streams and returns the values
// and rows that they have under this App's rules.
func (c *emissionChange) claims(ctx context.Context) (*v.RebuildClaimsRequest, error) {
	var at claimCursor
	if s := c.op.GetRebuildCursor(); s != "" {
		if err := json.Unmarshal([]byte(s), &at); err != nil {
			return nil, connect.NewError(connect.CodeDataLoss, "the cursor of the claims is damaged").WithCause(err)
		}
	}
	req := v.RebuildClaimsRequest_builder{Stage: c.stage(ctx), Cursor: c.op.GetRebuildCursor()}.Build()
	page, streams := &claimPage{req: req}, 0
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
			list, err := c.app.cell.ListStreams(ctx, v.Inspection_ListStreamsRequest_builder{StreamType: typ, AfterId: at.After, Limit: cellatomic.MaxClaims}.Build())
			if err != nil {
				return nil, err
			}
			for _, s := range list.GetStreams() {
				holds, err := held(ctx, s.GetStreamId(), c.op.GetNamespaces())
				if err != nil {
					return nil, err
				}
				if s.GetStreamId() != at.Stream {
					at.Stream, at.Skip = "", 0
				}
				if done := page.add(typ, s.GetStreamId(), holds, at.Skip); done < holds.size() {
					at.Stream, at.Skip = s.GetStreamId(), done
					return next()
				}
				at = claimCursor{Type: typ, After: s.GetStreamId()}
				// Streams without a claim take time to read as well.
				if streams++; page.values == cellatomic.MaxClaims || streams == cellatomic.MaxClaims {
					return next()
				}
			}
			if list.GetNextId() == "" {
				break
			}
			at.After = list.GetNextId()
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
// events, and its rows in the lists of these names.
func (s *Stream[S, E]) held(ctx context.Context, id string, namespaces []string) (holding, error) {
	ref := s.ref(id)
	var state S
	stored := false
	lists := slices.DeleteFunc(slices.Clone(s.lists), func(l streamList[S]) bool { return !slices.Contains(namespaces, l.name) })
	held := map[cellatomic.Key]bool{}
	for after := uint64(0); ; {
		page, err := s.app.cell.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: s.typ, StreamId: id, AfterVersion: after, Limit: 256}.Build())
		if err != nil {
			return holding{}, err
		}
		for _, rec := range page.GetRecords() {
			after = rec.GetVersion()
			name, data := rec.GetEvent().GetEventCase(), rec.GetEvent().GetData()
			field := s.oneof.Fields().ByName(protoreflect.Name(name))
			if field == nil || !cellatomic.HoldsOnly(data, field.Number()) {
				return holding{}, unreadable{connect.Errorf(connect.CodeFailedPrecondition, "this release does not know the event %q of %s version %d, which may claim unique values or change a list", name, ref, after)}
			}
			ops, err := s.uniqueOps(ref, after, []store.NewEvent{{Case: name, Data: data}})
			if err != nil {
				return holding{}, unreadable{connect.Errorf(connect.CodeFailedPrecondition, "the claims of %s version %d: %v", ref, after, err)}
			}
			if stored = true; len(lists) > 0 {
				event, err := s.decode(store.Record{Stream: ref, Version: after, Case: name, Data: data})
				if err != nil {
					return holding{}, unreadable{connect.Errorf(connect.CodeFailedPrecondition, "%s version %d: %v", ref, after, err)}
				}
				state = state.Apply(event)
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
	out := holding{claims: slices.SortedFunc(maps.Keys(held), cellatomic.Key.Compare)}
	if !stored {
		return out, nil // It was deleted since it was listed.
	}
	for _, l := range lists {
		row, err := l.row(state, id)
		if err != nil {
			return holding{}, unreadable{connect.Errorf(connect.CodeFailedPrecondition, "%v", err)}
		}
		if len(row.GetKeys()) > 0 {
			out.rows = append(out.rows, row)
		}
	}
	return out, nil
}
