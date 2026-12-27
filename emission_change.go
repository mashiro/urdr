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

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/operator"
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
		case emission.IsBlocked(err):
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
