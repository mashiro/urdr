// Package adminsvc implements urdr.v1.AdminService on a store, once for
// both of the ways it is served: by an application's admin server
// (urdr.AdminServer), which knows the application's types, and by a
// console reading the database alone. What differs between them comes in
// through App.
package adminsvc

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// RecordEvery is how often a running process records again what its App
// registered, and ForgetAfter how far behind the latest recording a
// stream type, group falls before a console reading the
// database alone takes it as gone: no process runs it any more.
const (
	RecordEvery = 10 * time.Minute
	ForgetAfter = time.Hour
)

// Reader provides application data and operator controls.
type Reader interface {
	// Application is what the application registered.
	Application(ctx context.Context) (*urdrv1.Application, error)
	// Events returns what reads the events, as the application is now.
	Events(ctx context.Context) (Events, error)
	// Pause makes the group begin no more reactions until ResumeReactor
	// makes it go on, as ops.Pause and ops.Resume do.
	Pause(ctx context.Context, reactor string) error
	ResumeReactor(ctx context.Context, reactor string) error
	// SetHandlerVersion hands the group to the processes registering the
	// version.
	SetHandlerVersion(ctx context.Context, reactor string, version uint64) error
	// Actor is who calls, for the requests they make.
	Actor(ctx context.Context) string
	// State is a stream's state at the version (the latest when 0) in JSON,
	// the state before that version's event (the initial state for version
	// 1), and the version it is at.
	State(ctx context.Context, streamType, id string, version uint64) (json, previous string, at uint64, err error)
}

// Events reads an application's stored events and scheduled commands.
type Events interface {
	// Readable reports whether the stream type's events can be read.
	Readable(streamType string) bool
	// Event returns a stored event of a readable stream type as
	// AdminService returns it.
	Event(r store.Record) (*urdrv1.AdminEvent, error)
	// Command returns a scheduled command's data, a message of the type
	// named, in proto3 JSON, or nothing when it cannot decode it.
	Command(name string, data []byte) string
}

// Service implements urdrv1connect.AdminServiceHandler.
type Service struct {
	app  CellApp
	cell CellReader
	// stopped ends the watches when Stop is called.
	stopped context.Context
	stop    context.CancelFunc
}

var _ urdrv1connect.AdminServiceHandler = (*Service)(nil)

// Stop ends the watches (WatchEvents) running and those started later, as
// a server shutting down does: an http.Server's Shutdown waits for them
// otherwise, since it does not end the requests' contexts.
func (s *Service) Stop() {
	s.stop()
}

// GetApplication implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetApplication(ctx context.Context, _ *urdrv1.GetApplicationRequest) (*urdrv1.GetApplicationResponse, error) {
	app, err := s.app.Application(ctx)
	if err != nil {
		return nil, err
	}
	return urdrv1.GetApplicationResponse_builder{Application: app}.Build(), nil
}

// GetStatus implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetStatus(ctx context.Context, _ *urdrv1.GetStatusRequest) (*urdrv1.GetStatusResponse, error) {
	return s.app.CellStatus(ctx)
}

// ActivityLimit is how many of the latest events GetActivity counts at
// most, so that it reads a bounded part of the events.
const ActivityLimit = 100_000

// GetActivity implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetActivity(ctx context.Context, req *urdrv1.GetActivityRequest) (*urdrv1.GetActivityResponse, error) {
	window := time.Hour
	if req.HasWindow() {
		window = req.GetWindow().AsDuration()
	}
	if window < time.Minute || window > 7*24*time.Hour {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "window %s: want at least a minute and at most a week", window)
	}
	bucket := window / 60
	if req.HasBucket() {
		bucket = req.GetBucket().AsDuration()
	}
	bucket = min(max(bucket, time.Minute, window/1000), window)
	// The buckets end now, whole from start.
	n := (window + bucket - 1) / bucket
	start := time.Now().Add(-n * bucket).Truncate(time.Second)
	a, err := s.activity(ctx, start, bucket)
	if err != nil {
		return nil, err
	}
	counts := make([]*urdrv1.ActivityCount, 0, len(a.Counts))
	for _, c := range a.Counts {
		// An event stored at the moment the call began falls past the last
		// bucket.
		b := min(uint32(c.Bucket), uint32(n-1))
		counts = append(counts, urdrv1.ActivityCount_builder{
			Bucket: b, StreamType: c.StreamType, Event: c.Event, Count: uint32(c.Count),
		}.Build())
	}
	return urdrv1.GetActivityResponse_builder{
		TotalEvents: a.TotalEvents,
		Start:       timestamppb.New(start),
		Bucket:      durationpb.New(bucket),
		Buckets:     uint32(n),
		Counts:      counts,
		Partial:     a.Partial,
	}.Build(), nil
}

func progressMessages(ps []Progress) []*urdrv1.Progress {
	out := make([]*urdrv1.Progress, len(ps))
	for i, p := range ps {
		f := p.Failure
		b := urdrv1.Progress_builder{
			Name:           p.Name,
			TotalEvents:    p.TotalEvents,
			Behind:         p.Behind,
			Lag:            durationpb.New(p.Lag),
			Parked:         uint32(p.Parked),
			Error:          f.Error,
			Stopped:        f.Stopped,
			Failing:        p.Failing,
			Paused:         p.Paused,
			HandlerVersion: p.HandlerVersion,
		}
		if !f.Since.IsZero() {
			b.Since = timestamppb.New(f.Since)
		}
		if !f.UpdatedAt.IsZero() {
			b.UpdatedAt = timestamppb.New(f.UpdatedAt)
		}
		out[i] = b.Build()
		p.Describe(out[i])
	}
	return out
}

func (s *Service) SkipFailedEvent(ctx context.Context, req *urdrv1.SkipFailedEventRequest) (*urdrv1.SkipFailedEventResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	_, err := s.cell.SkipFailure(ctx, urdrv1.SkipFailureRequest_builder{Subscriber: req.GetName(), Position: req.GetPosition(), Actor: s.app.Actor(ctx)}.Build())
	return &urdrv1.SkipFailedEventResponse{}, err
}

// PauseReactor implements urdrv1connect.AdminServiceHandler.
func (s *Service) PauseReactor(ctx context.Context, req *urdrv1.PauseReactorRequest) (*urdrv1.PauseReactorResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	return &urdrv1.PauseReactorResponse{}, s.app.Pause(ctx, req.GetName())
}

// ResumeReactor implements urdrv1connect.AdminServiceHandler.
func (s *Service) ResumeReactor(ctx context.Context, req *urdrv1.ResumeReactorRequest) (*urdrv1.ResumeReactorResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	return &urdrv1.ResumeReactorResponse{}, s.app.ResumeReactor(ctx, req.GetName())
}

// SetReactorHandlerVersion implements urdrv1connect.AdminServiceHandler.
func (s *Service) SetReactorHandlerVersion(ctx context.Context, req *urdrv1.SetReactorHandlerVersionRequest) (*urdrv1.SetReactorHandlerVersionResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	return &urdrv1.SetReactorHandlerVersionResponse{}, s.app.SetHandlerVersion(ctx, req.GetName(), req.GetHandlerVersion())
}

// ListParkedStreams implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListParkedStreams(ctx context.Context, req *urdrv1.ListParkedStreamsRequest) (*urdrv1.ListParkedStreamsResponse, error) {
	if err := s.reactor(ctx, req.GetName()); err != nil {
		return nil, err
	}
	var out urdrv1.ListParkedStreamsResponse_builder
	after := ""
	for {
		page, err := s.cell.ListParked(ctx, urdrv1.ListParkedRequest_builder{Subscriber: req.GetName(), After: after}.Build())
		if err != nil {
			return nil, err
		}
		for _, f := range page.GetStreams() {
			p := urdrv1.ParkedStream_builder{StreamType: f.GetStreamType(), StreamId: f.GetStreamId(), Version: f.GetVersion(), Position: f.GetPosition(), Error: f.GetError(), Failures: f.GetFailures(), Waiting: f.GetWaiting()}
			if n := f.GetSinceMicros(); n != 0 {
				p.Since = timestamppb.New(time.UnixMicro(n))
			}
			if n := f.GetRetryMicros(); n != 0 {
				p.RetryAt = timestamppb.New(time.UnixMicro(n))
			}
			out.Streams = append(out.Streams, p.Build())
		}
		if after = page.GetNext(); after == "" {
			return out.Build(), nil
		}
	}
}

// ListRunningErasures implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListRunningErasures(ctx context.Context, _ *urdrv1.ListRunningErasuresRequest) (*urdrv1.ListRunningErasuresResponse, error) {
	all, err := s.cell.ListErasures(ctx, &urdrv1.ListErasuresRequest{})
	if err != nil {
		return nil, err
	}
	return urdrv1.ListRunningErasuresResponse_builder{Erasures: all.GetErasures(), RecordedOutside: all.GetRecordedOutside()}.Build(), nil
}

// reactor checks that the application has the group.
func (s *Service) reactor(ctx context.Context, name string) error {
	app, err := s.app.Application(ctx)
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(app.GetReactors(), func(r *urdrv1.Reactor) bool { return r.GetName() == name }) {
		return connect.Errorf(connect.CodeNotFound, "no group is named %q", name)
	}
	return nil
}

// ListRequests implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListRequests(ctx context.Context, req *urdrv1.ListRequestsRequest) (*urdrv1.ListRequestsResponse, error) {
	filter := cellstate.RequestFilter{Name: req.GetName(), Operation: req.GetOperationId(), Before: req.GetBefore(), Limit: req.GetLimit()}
	if req.HasSince() {
		filter.Since = req.GetSince().AsTime()
	}
	if req.HasUntil() {
		filter.Until = req.GetUntil().AsTime()
	}
	page, next, err := cellstate.Requests(ctx, s.cell, filter)
	if err != nil {
		return nil, err
	}
	out := urdrv1.ListRequestsResponse_builder{Next: next}
	for _, op := range page {
		out.Requests = append(out.Requests, requestMessage(op))
	}
	return out.Build(), nil
}

// defaultSchedules is how many scheduled commands ListScheduledCommands
// lists without a limit.
const defaultSchedules = 100

// ListScheduledCommands implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListScheduledCommands(ctx context.Context, req *urdrv1.ListScheduledCommandsRequest) (*urdrv1.ListScheduledCommandsResponse, error) {
	limit := int(req.GetLimit())
	if limit == 0 {
		limit = defaultSchedules
	}
	names, err := s.names(ctx)
	if err != nil {
		return nil, err
	}
	f := store.ScheduleFilter{Command: req.GetCommand(), Limit: limit}
	switch {
	case req.GetReactor() != "" && req.GetProcessingId() != "":
		return nil, connect.NewError(connect.CodeInvalidArgument, "a timer belongs to a group or to a processing ID, so select one of them")
	case req.GetReactor() != "":
		f.Owner = store.TimerOwner{Kind: store.TimerOfReactor, Name: req.GetReactor()}
	case req.GetProcessingId() != "":
		f.Owner = store.TimerOwner{Kind: store.TimerOfAction, Name: names.stored(req.GetProcessingId())}
	}
	if req.GetAfterKey() != "" {
		if !req.HasAfterNextAt() {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "after_key needs after_next_at")
		}
		f.After = store.Scheduled{Key: req.GetAfterKey(), Next: req.GetAfterNextAt().AsTime()}
	}
	scheduled, err := cellstate.Schedules(ctx, s.cell, f)
	if err != nil {
		return nil, engine.Failure(err)
	}
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*urdrv1.ScheduledCommand, len(scheduled))
	for i, sc := range scheduled {
		c := urdrv1.ScheduledCommand_builder{
			Key:           sc.Key,
			TimerId:       sc.Timer.ID,
			Command:       sc.Timer.Command,
			Json:          reader.Command(sc.Timer.Command, sc.Data),
			Size:          uint32(len(sc.Data)),
			DueAt:         timestamppb.New(sc.Due),
			NextAt:        timestamppb.New(sc.Next),
			Attempts:      uint32(sc.Attempts),
			CausedBy:      sc.Origin.CausedBy,
			CorrelationId: sc.Origin.CorrelationID,
			Actor:         sc.Origin.Actor,
			Firing:        sc.Firing,
			Held:          sc.Held,
		}
		switch sc.Timer.Kind {
		case store.TimerOfReactor:
			c.Reactor = sc.Timer.Owner
		case store.TimerOfAction:
			c.ProcessingId, c.HandlerName = sc.Timer.Owner, names.handler(sc.Timer.Owner)
		case store.TimerDirect:
		}
		out[i] = c.Build()
	}
	return urdrv1.ListScheduledCommandsResponse_builder{Commands: out}.Build(), nil
}

// CancelScheduledCommand implements urdrv1connect.AdminServiceHandler.
func (s *Service) CancelScheduledCommand(ctx context.Context, req *urdrv1.CancelScheduledCommandRequest) (*urdrv1.CancelScheduledCommandResponse, error) {
	kind := urdrv1.TimerDecision_KIND_CANCEL
	if req.GetGiveUp() {
		kind = urdrv1.TimerDecision_KIND_GIVE_UP
	}
	_, err := s.decide(ctx, req.GetKey(), func(store.Scheduled) (*urdrv1.TimerDecision, error) {
		return urdrv1.TimerDecision_builder{Kind: kind}.Build(), nil
	})
	if err != nil {
		return nil, err
	}
	return &urdrv1.CancelScheduledCommandResponse{}, nil
}

// RebookScheduledCommand implements urdrv1connect.AdminServiceHandler. A
// firing whose decision survived the restore has run, so it is closed. The
// lookup and the change are two transactions, but no process runs a command of
// an earlier epoch in between.
func (s *Service) RebookScheduledCommand(ctx context.Context, req *urdrv1.RebookScheduledCommandRequest) (*urdrv1.RebookScheduledCommandResponse, error) {
	if strings.TrimSpace(req.GetEvidence()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, "rebooking needs a reason for the record, such as a ticket")
	}
	key, err := s.decide(ctx, req.GetKey(), func(sc store.Scheduled) (*urdrv1.TimerDecision, error) {
		kind := urdrv1.TimerDecision_KIND_REBOOK
		if sc.Held && sc.Firing {
			decided, err := s.decided(ctx, sc)
			if err != nil {
				return nil, err
			}
			if decided {
				kind = urdrv1.TimerDecision_KIND_LINK
			}
		}
		return urdrv1.TimerDecision_builder{Kind: kind, Evidence: req.GetEvidence()}.Build(), nil
	})
	if connect.CodeOf(err) == connect.CodeNotFound {
		// The answer to an earlier call can have been lost.
		successor, lookup := cellstate.Rebooked(ctx, s.cell, req.GetKey())
		if lookup == nil {
			return urdrv1.RebookScheduledCommandResponse_builder{Key: successor}.Build(), nil
		}
		if !errors.Is(lookup, store.ErrNotScheduled) {
			return nil, lookup
		}
		// The restore can have removed a reservation that the ledger still has.
		if recorded, ok := s.cell.(recordedTimers); ok {
			key, lookup = recorded.RebookLost(ctx, req.GetKey(), s.app.Actor(ctx), req.GetEvidence())
			if !errors.Is(lookup, store.ErrNotScheduled) {
				err = lookup
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return urdrv1.RebookScheduledCommandResponse_builder{Key: key}.Build(), nil
}

// recordedTimers is a Cell with a ledger of its timers.
type recordedTimers interface {
	RebookLost(ctx context.Context, key, actor, evidence string) (string, error)
	ReviewTimers(context.Context) ([]recovery.TimerFinding, error)
}

var verdicts = map[recovery.TimerVerdict]urdrv1.ScheduledCommandVerdict{
	recovery.VerdictUnfired:     urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_UNFIRED,
	recovery.VerdictCanceled:    urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_CANCELED,
	recovery.VerdictFired:       urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_FIRED,
	recovery.VerdictDecided:     urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_DECIDED,
	recovery.VerdictUnconfirmed: urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_UNCONFIRMED,
	recovery.VerdictMissing:     urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_MISSING,
	recovery.VerdictConflict:    urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_CONFLICT,
}

// ReviewScheduledCommands implements urdrv1connect.AdminServiceHandler. Each
// page reads the whole ledger.
func (s *Service) ReviewScheduledCommands(ctx context.Context, req *urdrv1.ReviewScheduledCommandsRequest) (*urdrv1.ReviewScheduledCommandsResponse, error) {
	recorded, ok := s.cell.(recordedTimers)
	if !ok {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the admin server has no ledger of the timers: open the Cell with ops.RecordTimers")
	}
	findings, err := recorded.ReviewTimers(ctx)
	if err != nil {
		return nil, err
	}
	names, err := s.names(ctx)
	if err != nil {
		return nil, err
	}
	findings = slices.DeleteFunc(findings, func(f recovery.TimerFinding) bool { return f.Operation <= req.GetAfterKey() })
	findings = findings[:min(len(findings), int(cmp.Or(req.GetLimit(), defaultSchedules)))]
	out := make([]*urdrv1.ScheduledCommandEvidence, len(findings))
	for i, f := range findings {
		e := urdrv1.ScheduledCommandEvidence_builder{
			Key: f.Operation, Verdict: verdicts[f.Verdict], Detail: f.Detail, Held: f.Held, Command: f.Command, TimerId: f.Name, Epoch: f.Epoch,
		}
		switch store.TimerKind(f.Kind) {
		case store.TimerOfReactor:
			e.Reactor = f.Owner
		case store.TimerOfAction:
			e.ProcessingId, e.HandlerName = f.Owner, names.handler(f.Owner)
		case store.TimerDirect:
		}
		out[i] = e.Build()
	}
	return urdrv1.ReviewScheduledCommandsResponse_builder{Commands: out}.Build(), nil
}

// decide applies a decision to the scheduled command with the key.
func (s *Service) decide(ctx context.Context, key string, choose func(store.Scheduled) (*urdrv1.TimerDecision, error)) (string, error) {
	if key == "" {
		return "", connect.Errorf(connect.CodeInvalidArgument, "a scheduled command's key is not empty")
	}
	successor, err := cellstate.Decide(ctx, s.cell, key, func(sc store.Scheduled) (*urdrv1.TimerDecision, error) {
		d, err := choose(sc)
		if err == nil {
			d.SetActor(s.app.Actor(ctx))
		}
		return d, err
	})
	switch {
	case errors.Is(err, store.ErrNotScheduled):
		return "", connect.Errorf(connect.CodeNotFound, "no command is scheduled with the key %q", key)
	case err != nil:
		return "", err
	}
	return successor, nil
}

// decided reports whether the Cell has the decision of a scheduled command, also
// one on the streams that another release moved it to.
func (s *Service) decided(ctx context.Context, sc store.Scheduled) (bool, error) {
	if len(sc.Targets) == 0 {
		return false, connect.NewError(connect.CodeDataLoss, "the scheduled command names no stream")
	}
	at := &engine.Moved{Targets: sc.Targets, CommandID: sc.Key}
	for {
		found, rejection, err := s.outcome(ctx, sc, at)
		if err != nil || !found {
			return false, err
		}
		if at, err = engine.MovedTo(rejection); err != nil || at == nil {
			return err == nil, err
		}
	}
}

func (s *Service) outcome(ctx context.Context, sc store.Scheduled, at *engine.Moved) (found bool, rejection []byte, err error) {
	first := urdrv1.LookupDecisionRequest_builder{
		StreamType: at.Targets[0].Type, StreamId: at.Targets[0].ID, Command: sc.Timer.Command, CommandId: at.CommandID, Payload: sc.InputDigest,
	}.Build()
	if len(at.Targets) == 1 {
		res, err := s.cell.LookupDecision(ctx, first)
		return res.HasOutcome(), res.GetOutcome().GetRejection(), err
	}
	res, err := s.cell.LookupAtomic(ctx, urdrv1.LookupAtomicRequest_builder{First: first, SecondStreamType: at.Targets[1].Type, SecondStreamId: at.Targets[1].ID}.Build())
	return res.HasOutcome(), res.GetOutcome().GetRejection(), err
}

var requestKinds = map[cellstate.RequestKind]urdrv1.RequestKind{
	cellstate.RequestViewApplied:         urdrv1.RequestKind_REQUEST_KIND_VIEW_APPLIED,
	cellstate.RequestResume:              urdrv1.RequestKind_REQUEST_KIND_RESUME,
	cellstate.RequestSkipFailed:          urdrv1.RequestKind_REQUEST_KIND_SKIP_FAILED,
	cellstate.RequestUnschedule:          urdrv1.RequestKind_REQUEST_KIND_UNSCHEDULE,
	cellstate.RequestGiveUpFiring:        urdrv1.RequestKind_REQUEST_KIND_GIVE_UP_FIRING,
	cellstate.RequestRebook:              urdrv1.RequestKind_REQUEST_KIND_REBOOK,
	cellstate.RequestPause:               urdrv1.RequestKind_REQUEST_KIND_PAUSE,
	cellstate.RequestHandlerVersion:      urdrv1.RequestKind_REQUEST_KIND_HANDLER_VERSION,
	cellstate.RequestReconcileSend:       urdrv1.RequestKind_REQUEST_KIND_RECONCILE_SEND,
	cellstate.RequestEmissionChange:      urdrv1.RequestKind_REQUEST_KIND_EMISSION_CHANGE,
	cellstate.RequestGroupHandover:       urdrv1.RequestKind_REQUEST_KIND_GROUP_HANDOVER,
	cellstate.RequestViewSwitch:          urdrv1.RequestKind_REQUEST_KIND_VIEW_SWITCH,
	cellstate.RequestStreamErasure:       urdrv1.RequestKind_REQUEST_KIND_STREAM_ERASURE,
	cellstate.RequestReconcileFixedSends: urdrv1.RequestKind_REQUEST_KIND_RECONCILE_FIXED_SENDS,
}

func requestMessage(r cellstate.Request) *urdrv1.Request {
	return urdrv1.Request_builder{
		Id:             r.ID,
		Kind:           requestKinds[r.Kind],
		OperationId:    r.Operation,
		Stage:          emission.NamedStage(r.Stage),
		Name:           r.Name,
		Position:       r.Position,
		Error:          r.Error,
		Actor:          r.Actor,
		RequestedAt:    timestamppb.New(r.RequestedAt),
		HandlerVersion: r.HandlerVersion,
		Evidence:       r.Evidence,
	}.Build()
}

// defaultPage limits stream listings and history reads when the caller omits a limit.
const defaultPage = 100

// ListStreams implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListStreams(ctx context.Context, req *urdrv1.ListStreamsRequest) (*urdrv1.ListStreamsResponse, error) {
	if _, err := s.eventReader(ctx, req.GetStreamType()); err != nil {
		return nil, err
	}

	out, err := s.cell.ListStreams(ctx, urdrv1.Inspection_ListStreamsRequest_builder{StreamType: req.GetStreamType(), AfterId: req.GetAfterId(), IdPrefix: req.GetIdPrefix(), Limit: req.GetLimit()}.Build())
	if err != nil {
		return nil, err
	}
	return urdrv1.ListStreamsResponse_builder{Streams: out.GetStreams(), NextId: out.GetNextId()}.Build(), nil
}

// ReadStream implements urdrv1connect.AdminServiceHandler.
func (s *Service) ReadStream(ctx context.Context, req *urdrv1.ReadStreamRequest) (*urdrv1.ReadStreamResponse, error) {
	reader, err := s.eventReader(ctx, req.GetStreamType())
	if err != nil {
		return nil, err
	}
	limit := cmp.Or(int(req.GetLimit()), defaultPage)

	return s.readCellStream(ctx, reader, req, limit)
}

// GetEvent implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetEvent(ctx context.Context, req *urdrv1.GetEventRequest) (*urdrv1.GetEventResponse, error) {
	return s.readCellEvent(ctx, req)
}

// GetStreamState implements urdrv1connect.AdminServiceHandler.
func (s *Service) GetStreamState(ctx context.Context, req *urdrv1.GetStreamStateRequest) (*urdrv1.GetStreamStateResponse, error) {
	if req.GetStreamId() == "" {
		return nil, connect.Errorf(connect.CodeInvalidArgument, "no stream id")
	}
	json, previous, at, err := s.app.State(ctx, req.GetStreamType(), req.GetStreamId(), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return urdrv1.GetStreamStateResponse_builder{Json: json, PreviousJson: previous, Version: at}.Build(), nil
}

// maxLatest is how many of the latest events WatchEvents looks at first at
// most, checkpointEvery how many events it leaves out in a row before it
// sends a checkpoint, and quietEvery how long it goes without sending
// before it sends one.
const (
	maxLatest       = 1000
	checkpointEvery = 100
)

var quietEvery = 30 * time.Second

// WatchEvents implements urdrv1connect.AdminServiceHandler.
func (s *Service) WatchEvents(ctx context.Context, req *urdrv1.WatchEventsRequest, stream urdrv1connect.AdminServiceWatchEventsServerStream) error {
	if s.stopped.Err() != nil {
		return connect.Errorf(connect.CodeUnavailable, "the server is stopping")
	}
	if req.GetLatest() > maxLatest {
		return connect.Errorf(connect.CodeInvalidArgument, "latest is %d, more than %d", req.GetLatest(), maxLatest)
	}
	types := req.GetStreamTypes()
	reader, err := s.eventReader(ctx, types...)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.stopped, cancel)()

	var mu sync.Mutex
	var passed string
	var left int
	sentAt := time.Now()
	checkpoint := func(cur string) error {
		left, sentAt = 0, time.Now()
		return stream.Send(urdrv1.WatchEventsResponse_builder{Cursor: cur}.Build())
	}
	readAt := time.Now()
	send := func(r store.Record, cur string) error {
		mu.Lock()
		defer mu.Unlock()
		if time.Since(readAt) > time.Minute {
			if reader, err = s.eventReader(ctx, types...); err != nil {
				return err
			}
			readAt = time.Now()
		}
		if (len(types) == 0 || slices.Contains(types, r.Stream.Type)) && reader.Readable(r.Stream.Type) {
			e, err := s.readEvent(ctx, reader, r)
			if err != nil {
				return engine.Failure(err)
			}
			left, sentAt = 0, time.Now()
			if err := stream.Send(urdrv1.WatchEventsResponse_builder{Event: e, Cursor: cur}.Build()); err != nil {
				return err
			}
			passed = cur
			return nil
		}
		passed = cur
		if left++; left == checkpointEvery {
			return checkpoint(cur)
		}
		return nil
	}

	latest, startCursor, follow, err := s.openWatch(ctx, req)
	if err != nil {
		return err
	}
	for _, r := range latest {
		if err := send(r, startCursor); err != nil {
			return err
		}
	}
	passed = startCursor
	if err := checkpoint(startCursor); err != nil {
		return err
	}

	every := quietEvery
	quieted := make(chan struct{})
	defer func() {
		cancel()
		<-quieted
	}()
	go func() {
		defer close(quieted)
		t := time.NewTicker(every / 3)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			mu.Lock()
			var err error
			if time.Since(sentAt) >= every {
				err = checkpoint(passed)
			}
			mu.Unlock()
			if err != nil {
				cancel()
				return
			}
		}
	}()
	err = follow(ctx, send)
	var ce *connect.Error
	switch {
	case errors.Is(err, store.ErrUnknownPosition):
		return connect.NewError(connect.CodeInvalidArgument, "cursor is ahead of the event store")
	case ctx.Err() != nil:
		return nil
	case errors.As(err, &ce):
		return err
	default:
		return engine.Failure(err)
	}
}

// eventReader checks every requested stream type before reading any events.
func (s *Service) eventReader(ctx context.Context, types ...string) (Events, error) {
	reader, err := s.app.Events(ctx)
	if err != nil {
		return nil, err
	}
	for _, typ := range types {
		if !reader.Readable(typ) {
			return nil, notReadable(typ)
		}
	}
	return reader, nil
}

func notReadable(streamType string) error {
	return connect.Errorf(connect.CodeNotFound, "no stream type %q can be read", streamType)
}

// Status summarizes groups, and schedules.
type Status struct {
	Reactors []Progress
	Overdue  int
	// Audit and Operations are those of the Cell.
	Audit      *urdrv1.AuditStatus
	Operations []*urdrv1.RunningOperation
	Ledgers    []*urdrv1.LedgerStatus
}

// Progress summarizes one group across all shards.
type Progress struct {
	Source         string
	Name           string
	TotalEvents    uint64
	Behind         uint64
	Lag            time.Duration
	Parked         int
	Failure        store.Failure
	Failing        string
	Paused         bool
	HandlerVersion uint64
	cellstate.Standing
}

func (s *Service) readEvent(ctx context.Context, reader Events, r store.Record) (*urdrv1.AdminEvent, error) {
	return reader.Event(r)
}

// ListPendingSends implements urdrv1connect.AdminServiceHandler.
func (s *Service) ListPendingSends(ctx context.Context, req *urdrv1.ListPendingSendsRequest) (*urdrv1.ListPendingSendsResponse, error) {
	names, err := s.names(ctx)
	if err != nil {
		return nil, err
	}
	out, err := cellstate.PendingSends(ctx, s.cell, req)
	if err != nil {
		return nil, err
	}
	for _, send := range out.GetSends() {
		send.SetHandlerName(names.handler(send.GetProcessingId()))
		send.SetEffectName(names.effect(send.GetProcessingId(), send.GetName()))
	}
	return out, nil
}
