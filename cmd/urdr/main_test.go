package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	urdrtestv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// fakeAdmin answers AdminService's RPCs with fixed responses and records
// the requests.
type fakeAdmin struct {
	urdrv1connect.UnimplementedAdminServiceHandler

	// unknown adds an event of a type reflection does not know to a page.
	unknown bool
	// statusErr is GetStatus's error, if any.
	statusErr error
	// GetStatus has them too.
	audit      *urdrv1.AuditStatus
	operations []*urdrv1.RunningOperation
	ledgers    []*urdrv1.LedgerStatus
	unresolved []*urdrv1.Progress

	mu       sync.Mutex
	calls    []string
	auth     []string
	readReqs []*urdrv1.ReadStreamRequest
}

func (f *fakeAdmin) record(ctx context.Context, call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
	if info, ok := connect.CallInfoForServerContext(ctx); ok {
		f.auth = append(f.auth, info.RequestHeader().Get("Authorization"))
	}
}

func (f *fakeAdmin) GetStatus(ctx context.Context, _ *urdrv1.GetStatusRequest) (*urdrv1.GetStatusResponse, error) {
	f.record(ctx, "GetStatus")
	if f.statusErr != nil {
		return nil, f.statusErr
	}
	return urdrv1.GetStatusResponse_builder{
		Reactors: append([]*urdrv1.Progress{
			urdrv1.Progress_builder{Name: "mailer", TotalEvents: 15, Lag: durationpb.New(0)}.Build(),
			urdrv1.Progress_builder{Name: "biller", TotalEvents: 14, Behind: 1, Lag: durationpb.New(time.Second), Paused: true}.Build(),
		}, f.unresolved...),
		Overdue:    2,
		Audit:      f.audit,
		Operations: f.operations,
		Ledgers:    f.ledgers,
	}.Build(), nil
}

func (f *fakeAdmin) PauseReactor(ctx context.Context, req *urdrv1.PauseReactorRequest) (*urdrv1.PauseReactorResponse, error) {
	f.record(ctx, "PauseReactor "+req.GetName())
	if req.GetName() != "mailer" {
		return nil, connect.Errorf(connect.CodeNotFound, "no reactor is named %q", req.GetName())
	}
	return &urdrv1.PauseReactorResponse{}, nil
}

func (f *fakeAdmin) SetReactorHandlerVersion(ctx context.Context, req *urdrv1.SetReactorHandlerVersionRequest) (*urdrv1.SetReactorHandlerVersionResponse, error) {
	f.record(ctx, fmt.Sprintf("SetReactorHandlerVersion %s %d", req.GetName(), req.GetHandlerVersion()))
	return &urdrv1.SetReactorHandlerVersionResponse{}, nil
}

func (f *fakeAdmin) ResumeReactor(ctx context.Context, req *urdrv1.ResumeReactorRequest) (*urdrv1.ResumeReactorResponse, error) {
	f.record(ctx, "ResumeReactor "+req.GetName())
	switch req.GetName() {
	case "mailer":
		return &urdrv1.ResumeReactorResponse{}, nil
	case "idle":
		return nil, connect.Errorf(connect.CodeFailedPrecondition, "reactor idle is not paused")
	}
	return nil, connect.Errorf(connect.CodeNotFound, "no reactor is named %q", req.GetName())
}

func (f *fakeAdmin) SkipFailedEvent(ctx context.Context, req *urdrv1.SkipFailedEventRequest) (*urdrv1.SkipFailedEventResponse, error) {
	f.record(ctx, "SkipFailedEvent "+req.GetName()+" "+req.GetPosition())
	return &urdrv1.SkipFailedEventResponse{}, nil
}

func (f *fakeAdmin) ListRunningErasures(ctx context.Context, _ *urdrv1.ListRunningErasuresRequest) (*urdrv1.ListRunningErasuresResponse, error) {
	f.record(ctx, "ListRunningErasures")
	return urdrv1.ListRunningErasuresResponse_builder{Erasures: []*urdrv1.StreamErasure{
		urdrv1.StreamErasure_builder{OperationId: "forget-1", StreamType: "account", StreamId: "acc-1", Stage: urdrv1.StreamErasure_STAGE_PREPARING}.Build(),
		urdrv1.StreamErasure_builder{OperationId: "forget-2", StreamType: "account", StreamId: "acc-2", Stage: urdrv1.StreamErasure_STAGE_DECIDED, RecordedOutside: true,
			Participants: []*urdrv1.ErasureParticipant{
				urdrv1.ErasureParticipant_builder{View: "ledger", State: urdrv1.ErasureParticipant_STATE_ERASED}.Build(),
				urdrv1.ErasureParticipant_builder{View: "totals", State: urdrv1.ErasureParticipant_STATE_READY}.Build(),
			}}.Build(),
	}}.Build(), nil
}

func (f *fakeAdmin) ListParkedStreams(ctx context.Context, req *urdrv1.ListParkedStreamsRequest) (*urdrv1.ListParkedStreamsResponse, error) {
	f.record(ctx, "ListParkedStreams "+req.GetName())
	if req.GetName() != "ledger" {
		return nil, connect.Errorf(connect.CodeNotFound, "no reactor is named %q", req.GetName())
	}
	at := time.Date(2026, 10, 18, 1, 2, 3, 0, time.UTC)
	return urdrv1.ListParkedStreamsResponse_builder{Streams: []*urdrv1.ParkedStream{
		urdrv1.ParkedStream_builder{StreamType: "account", StreamId: "acc-1", Version: 7, Position: "1:7", Error: "bad amount", Failures: 3, Since: timestamppb.New(at), RetryAt: timestamppb.New(at.Add(time.Second))}.Build(),
		urdrv1.ParkedStream_builder{StreamType: "account", StreamId: "acc-2", Version: 2}.Build(),
		urdrv1.ParkedStream_builder{StreamType: "account", StreamId: "acc-3", Version: 4, Position: "2:9", Error: "the View has not applied it", Waiting: true}.Build(),
	}}.Build(), nil
}

func (f *fakeAdmin) ReadStream(ctx context.Context, req *urdrv1.ReadStreamRequest) (*urdrv1.ReadStreamResponse, error) {
	f.record(ctx, "ReadStream "+req.GetStreamType()+" "+req.GetStreamId())
	f.mu.Lock()
	f.readReqs = append(f.readReqs, req)
	f.mu.Unlock()
	opened, err := anypb.New(urdrtestv1.AccountEvent_builder{Opened: urdrtestv1.Opened_builder{Email: "a@example.com"}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	deposited, err := anypb.New(urdrtestv1.AccountEvent_builder{Deposited: urdrtestv1.Deposited_builder{Amount: 5}.Build()}.Build())
	if err != nil {
		return nil, err
	}
	at := timestamppb.New(time.Date(2026, 10, 18, 1, 2, 3, 0, time.UTC))
	events := []*urdrv1.AdminEvent{
		urdrv1.AdminEvent_builder{Json: `{"opened": {"email": "a@example.com"}}`, Upcast: true, Event: urdrv1.Event_builder{
			StreamType: "account", StreamId: req.GetStreamId(), Version: 1, Position: "2:4", RecordedAt: at, Event: opened,
			Metadata: urdrv1.Metadata_builder{Command: "urdrtest.v1.OpenRequest", Actor: "alice"}.Build()}.Build()}.Build(),
		urdrv1.AdminEvent_builder{Json: `{"deposited":  {"amount": "5"}}`, Upcast: true, Event: urdrv1.Event_builder{
			StreamType: "account", StreamId: req.GetStreamId(), Version: 2, Position: "2:9", RecordedAt: at, Event: deposited,
			Metadata: urdrv1.Metadata_builder{Command: "urdrtest.v1.DepositRequest"}.Build()}.Build()}.Build(),
	}
	if f.unknown {
		events = append(events, urdrv1.AdminEvent_builder{Event: urdrv1.Event_builder{
			StreamType: "account", StreamId: req.GetStreamId(), Version: 3, Position: "2:11", RecordedAt: at,
			Event: &anypb.Any{TypeUrl: "type.googleapis.com/nothing.v1.Nothing", Value: []byte{8, 1}}}.Build()}.Build())
	}
	return urdrv1.ReadStreamResponse_builder{Events: events}.Build(), nil
}

func (f *fakeAdmin) GetEvent(ctx context.Context, req *urdrv1.GetEventRequest) (*urdrv1.GetEventResponse, error) {
	f.record(ctx, "GetEvent "+req.GetPosition())
	res, err := f.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "42"}.Build())
	if err != nil {
		return nil, err
	}
	return urdrv1.GetEventResponse_builder{Event: res.GetEvents()[0]}.Build(), nil
}

func (f *fakeAdmin) ListRequests(ctx context.Context, req *urdrv1.ListRequestsRequest) (*urdrv1.ListRequestsResponse, error) {
	f.record(ctx, "ListRequests "+req.GetName())
	at := timestamppb.New(time.Date(2026, 10, 18, 1, 2, 3, 0, time.UTC))
	if req.GetOperationId() == "omit-1" && req.GetBefore() == 9 && req.GetSince().AsTime().Equal(at.AsTime()) && req.GetUntil().AsTime().Equal(at.AsTime().Add(time.Hour)) {
		return urdrv1.ListRequestsResponse_builder{Next: 7}.Build(), nil
	}
	return urdrv1.ListRequestsResponse_builder{Requests: []*urdrv1.Request{
		urdrv1.Request_builder{Id: 2, Kind: urdrv1.RequestKind_REQUEST_KIND_SKIP_FAILED, Name: "mailer", Position: "1:7", Error: "bad amount",
			Actor: "ops", OperationId: "omit-1", RequestedAt: at}.Build(),
		urdrv1.Request_builder{Id: 1, Kind: urdrv1.RequestKind_REQUEST_KIND_HANDLER_VERSION, Name: "ledger",
			RequestedAt: at}.Build(),
		urdrv1.Request_builder{Id: 0, Kind: urdrv1.RequestKind_REQUEST_KIND_VIEW_SWITCH, Name: "list", OperationId: "s1", Stage: urdrv1.RunningOperation_STAGE_CUT,
			RequestedAt: at}.Build(),
	}}.Build(), nil
}

func (f *fakeAdmin) ListScheduledCommands(ctx context.Context, req *urdrv1.ListScheduledCommandsRequest) (*urdrv1.ListScheduledCommandsResponse, error) {
	f.record(ctx, "ListScheduledCommands "+req.GetCommand()+" "+req.GetReactor()+" "+req.GetProcessingId()+" "+strconv.FormatUint(uint64(req.GetLimit()), 10))
	at := timestamppb.New(time.Date(2026, 10, 18, 1, 2, 3, 0, time.UTC))
	return urdrv1.ListScheduledCommandsResponse_builder{Commands: []*urdrv1.ScheduledCommand{
		urdrv1.ScheduledCommand_builder{Key: "timer/bonus", TimerId: "bonus-1", Command: "urdrtest.v1.DepositRequest", DueAt: at, NextAt: at, Actor: "ops"}.Build(),
		urdrv1.ScheduledCommand_builder{Key: "timer/remind", Reactor: "mailer", TimerId: "remind/42", Command: "urdrtest.v1.DepositRequest", DueAt: at, NextAt: at}.Build(),
		urdrv1.ScheduledCommand_builder{Key: "timer/unpaid", ProcessingId: "unpaid", TimerId: "42", Command: "urdrtest.v1.DepositRequest", DueAt: at, NextAt: at, Firing: true, Attempts: 2}.Build(),
		urdrv1.ScheduledCommand_builder{Key: "timer/old", TimerId: "old", Command: "urdrtest.v1.DepositRequest", DueAt: at, NextAt: at, Held: true, Actor: "ops"}.Build(),
	}}.Build(), nil
}

func (f *fakeAdmin) ListStreams(ctx context.Context, req *urdrv1.ListStreamsRequest) (*urdrv1.ListStreamsResponse, error) {
	f.record(ctx, fmt.Sprintf("ListStreams %s %q %q %d", req.GetStreamType(), req.GetIdPrefix(), req.GetAfterId(), req.GetLimit()))
	at := timestamppb.New(time.Date(2026, 10, 18, 1, 2, 3, 0, time.UTC))
	return urdrv1.ListStreamsResponse_builder{Streams: []*urdrv1.StreamSummary{
		urdrv1.StreamSummary_builder{StreamType: req.GetStreamType(), StreamId: "41", Version: 3, UpdatedAt: at}.Build(),
		urdrv1.StreamSummary_builder{StreamType: req.GetStreamType(), StreamId: "42 b", Version: 1, UpdatedAt: at}.Build(),
	}}.Build(), nil
}

func (f *fakeAdmin) CancelScheduledCommand(ctx context.Context, req *urdrv1.CancelScheduledCommandRequest) (*urdrv1.CancelScheduledCommandResponse, error) {
	f.record(ctx, "CancelScheduledCommand "+req.GetKey()+" "+strconv.FormatBool(req.GetGiveUp()))
	return &urdrv1.CancelScheduledCommandResponse{}, nil
}

func (f *fakeAdmin) RebookScheduledCommand(ctx context.Context, req *urdrv1.RebookScheduledCommandRequest) (*urdrv1.RebookScheduledCommandResponse, error) {
	f.record(ctx, "RebookScheduledCommand "+req.GetKey()+" "+req.GetEvidence())
	if req.GetKey() == "timer/decided" {
		return &urdrv1.RebookScheduledCommandResponse{}, nil
	}
	return urdrv1.RebookScheduledCommandResponse_builder{Key: "timer/new"}.Build(), nil
}

func (f *fakeAdmin) ReviewScheduledCommands(ctx context.Context, req *urdrv1.ReviewScheduledCommandsRequest) (*urdrv1.ReviewScheduledCommandsResponse, error) {
	f.record(ctx, fmt.Sprintf("ReviewScheduledCommands %q %d", req.GetAfterKey(), req.GetLimit()))
	return urdrv1.ReviewScheduledCommandsResponse_builder{Commands: []*urdrv1.ScheduledCommandEvidence{
		urdrv1.ScheduledCommandEvidence_builder{Key: "timer/old", Verdict: urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_UNFIRED, Held: true, Command: "urdrtest.v1.DepositRequest", TimerId: "old", Detail: "no attempt"}.Build(),
		urdrv1.ScheduledCommandEvidence_builder{Key: "timer/ran", Verdict: urdrv1.ScheduledCommandVerdict_SCHEDULED_COMMAND_VERDICT_FIRED, Reactor: "mailer", Command: "urdrtest.v1.DepositRequest", TimerId: "remind", Detail: "may have run"}.Build(),
	}}.Build(), nil
}

func (f *fakeAdmin) WatchEvents(ctx context.Context, req *urdrv1.WatchEventsRequest, stream urdrv1connect.AdminServiceWatchEventsServerStream) error {
	f.record(ctx, fmt.Sprintf("WatchEvents %v %q %d", req.GetStreamTypes(), req.GetCursor(), req.GetLatest()))
	page, err := f.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "42"}.Build())
	if err != nil {
		return err
	}
	for _, e := range page.GetEvents() {
		if err := stream.Send(urdrv1.WatchEventsResponse_builder{Event: e}.Build()); err != nil {
			return err
		}
	}
	return stream.Send(urdrv1.WatchEventsResponse_builder{Cursor: "cur-9"}.Build())
}

func (f *fakeAdmin) GetStreamState(ctx context.Context, req *urdrv1.GetStreamStateRequest) (*urdrv1.GetStreamStateResponse, error) {
	f.record(ctx, fmt.Sprintf("GetStreamState %s %s %d", req.GetStreamType(), req.GetStreamId(), req.GetVersion()))
	return urdrv1.GetStreamStateResponse_builder{Json: `{"Open":true,"Balance":5}`, PreviousJson: `{"Open":true,"Balance":2}`, Version: 2}.Build(), nil
}

// serve serves the fake AdminService over HTTP/1.1 and unencrypted
// HTTP/2, as the admin server does, and returns its URL.
func serve(t *testing.T, f *fakeAdmin) string {
	t.Helper()
	server := connect.NewServer()
	urdrv1connect.RegisterAdminServiceHandler(server, f)
	mux := http.NewServeMux()
	connecthttp.Mount(mux, server)
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.Protocols = new(http.Protocols)
	srv.Config.Protocols.SetHTTP1(true)
	srv.Config.Protocols.SetUnencryptedHTTP2(true)
	srv.Start()
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestMain(m *testing.M) {
	if os.Getenv("URDR_TEST_MAIN") == "1" {
		main() // the command, for the tests of how it exits
	}
	os.Exit(m.Run())
}

// urdr runs the command line and returns its exit code and output.
func urdr(t *testing.T, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code = run(t.Context(), args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// lines returns the lines of s with their runs of spaces made single.
func lines(s string) []string {
	var out []string
	for l := range strings.Lines(s) {
		out = append(out, strings.Join(strings.Fields(l), " "))
	}
	return out
}

func TestStatusPrintsATable(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	code, stdout, stderr := urdr(t, "--addr", addr, "status")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := []string{
		"KIND NAME EVENTS BEHIND LAG PARKED VERSION STATE FAILING ERROR",
		"group mailer 15 0 0s 0 0 - - -",
		"group biller 14 1 1s 0 0 paused - -",
		"",
		"scheduled commands overdue: 2",
	}
	if got := lines(stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("stdout =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestStatusPrintsWhatIsUnresolved(t *testing.T) {
	t.Parallel()
	at := timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	const when = "2026-01-02T03:04:05Z"
	addr := serve(t, &fakeAdmin{
		unresolved: []*urdrv1.Progress{urdrv1.Progress_builder{Name: "list", TotalEvents: 15, Behind: 2, Lag: durationpb.New(time.Second),
			Oldest: "p1", OldestAt: at, FullShards: 1, FullSince: at, Waiting: 2, WaitingSince: at, UnknownSends: 3, UnknownSince: at, OperatorSkips: 4, Frozen: true}.Build()},
		audit: urdrv1.AuditStatus_builder{State: urdrv1.AuditStatus_STATE_STALE, SucceededAt: at, ExpiresAt: at}.Build(),
		operations: []*urdrv1.RunningOperation{urdrv1.RunningOperation_builder{Kind: urdrv1.RunningOperation_KIND_VIEW_SWITCH, Id: "s1",
			Stage: urdrv1.RunningOperation_STAGE_PREPARED, Number: 7, View: "list", BegunAt: at}.Build(),
			urdrv1.RunningOperation_builder{Kind: urdrv1.RunningOperation_KIND_GROUP_HANDOVER, Id: "h1", Stage: urdrv1.RunningOperation_STAGE_FROZEN,
				Number: 8, Groups: []string{"mail", "stock"}, BegunAt: at}.Build(),
			urdrv1.RunningOperation_builder{Kind: urdrv1.RunningOperation_KIND_STREAM_ERASURE, Id: "forget-1", Stage: urdrv1.RunningOperation_STAGE_DECIDED,
				StreamType: "account", StreamId: "acc-1", BegunAt: at}.Build()},
		ledgers: []*urdrv1.LedgerStatus{
			urdrv1.LedgerStatus_builder{Kind: urdrv1.LedgerStatus_KIND_TIMERS, State: urdrv1.LedgerStatus_STATE_OTHER, Id: "ledger-1"}.Build(),
			urdrv1.LedgerStatus_builder{Kind: urdrv1.LedgerStatus_KIND_WORK, State: urdrv1.LedgerStatus_STATE_READY, Id: "ledger-2", Reactors: []string{"mail", "stock"}}.Build(),
		},
	})
	code, stdout, stderr := urdr(t, "--addr", addr, "status")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := []string{
		"KIND NAME EVENTS BEHIND LAG PARKED VERSION STATE FAILING ERROR",
		"group mailer 15 0 0s 0 0 - - -",
		"group biller 14 1 1s 0 0 paused - -",
		"group list 15 2 1s 0 0 frozen - -",
		"",
		"NAME OLDEST OLDEST_AT FULL_SHARDS FULL_SINCE WAITING WAITING_SINCE UNKNOWN_SENDS UNKNOWN_SINCE OPERATOR_SKIPS",
		"list p1 " + when + " 1 " + when + " 2 " + when + " 3 " + when + " 4",
		"",
		"OPERATION ID STAGE NUMBER VIEW GROUPS STREAM BEGUN_AT",
		"view_switch s1 prepared 7 list - - " + when,
		"group_handover h1 frozen 8 - mail,stock - " + when,
		"stream_erasure forget-1 decided - - - account-acc-1 " + when,
		"",
		"LEDGER STATE ID REACTORS",
		"timers other ledger-1 -",
		"work ready ledger-2 mail,stock",
		"",
		"audit: stale, last success " + when + ", valid until " + when,
		"scheduled commands overdue: 2",
	}
	if got := lines(stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("stdout =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestStatusPrintsJSON(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	code, stdout, stderr := urdr(t, "status", "--json", "--addr", addr)
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	var got struct {
		Reactors []struct {
			Name    string
			Stopped *bool
			Paused  *bool
		}
		Overdue int
	}
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("%v in %s", err, stdout)
	}
	if len(got.Reactors) != 2 || got.Reactors[0].Stopped == nil || got.Reactors[0].Paused == nil || !*got.Reactors[1].Paused || got.Overdue != 2 {
		t.Errorf("stdout = %s", stdout)
	}
}

func TestCommandsSendTheirRequestsWithTheHeaders(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	addr := serve(t, f)
	for _, args := range [][]string{
		{"pause", "mailer"},
		{"resume", "mailer"},
		{"handler-version", "mailer", "1"},
		{"skip", "ledger"},
		{"skip", "--event", "3:13", "ledger"},
	} {
		code, stdout, stderr := urdr(t, append([]string{"--addr", addr, "-H", "Authorization: Bearer secret"}, args...)...)
		if code != 0 || stdout != "" || stderr != "" {
			t.Errorf("%v: exit code %d, stdout %q, stderr %q", args, code, stdout, stderr)
		}
	}
	want := []string{
		"PauseReactor mailer",
		"ResumeReactor mailer", "SetReactorHandlerVersion mailer 1", "SkipFailedEvent ledger ",
		"SkipFailedEvent ledger 3:13",
	}
	if strings.Join(f.calls, "; ") != strings.Join(want, "; ") {
		t.Errorf("calls = %q, want %q", f.calls, want)
	}
	if want := slices.Repeat([]string{"Bearer secret"}, len(want)); !slices.Equal(f.auth, want) {
		t.Errorf("Authorization = %q, want the -H header on every call", f.auth)
	}
}

func TestACommandGivesUpAfterTheTimeout(t *testing.T) {
	t.Parallel()
	// A server that takes connections and never answers.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	code, _, stderr := urdr(t, "--addr", l.Addr().String(), "--timeout", "100ms", "status")
	if code != 1 || !strings.Contains(stderr, "deadline_exceeded") || !strings.Contains(stderr, "--timeout 100ms") {
		t.Errorf("exit code %d, stderr %q", code, stderr)
	}
}

func TestAServersDeadlineIsNotTheTimeouts(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{statusErr: connect.Errorf(connect.CodeDeadlineExceeded, "the query timed out")})
	code, _, stderr := urdr(t, "--addr", addr, "status")
	if code != 1 || !strings.Contains(stderr, "the query timed out") || strings.Contains(stderr, "--timeout") {
		t.Errorf("exit code %d, stderr %q", code, stderr)
	}
}

func TestParkedListsTheStreams(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	code, stdout, stderr := urdr(t, "--addr", addr, "parked", "ledger")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := "TYPE ID VERSION POSITION FAILURES SINCE RETRY_AT ERROR\n" +
		"account acc-1 7 1:7 3 2026-10-18T01:02:03Z 2026-10-18T01:02:04Z bad amount\n" +
		"account acc-2 2 - 0 - - -\n" +
		"account acc-3 4 2:9 waiting - - the View has not applied it"
	if got := strings.Join(lines(stdout), "\n"); got != want {
		t.Errorf("stdout =\n%s\nwant\n%s", got, want)
	}
}

func TestErasuresTellsWhereTheyErase(t *testing.T) {
	t.Parallel()
	code, stdout, stderr := urdr(t, "--addr", serve(t, &fakeAdmin{}), "erasures")
	want := "OPERATION TYPE ID STAGE ERASES_FROM LEDGER\n" +
		"forget-1 account acc-1 preparing cell no\n" +
		"forget-2 account acc-2 decided cell, ledger (done), totals yes"
	if got := strings.Join(lines(stdout), "\n"); code != 0 || got != want {
		t.Errorf("exit code %d: %s\nstdout =\n%s\nwant\n%s", code, stderr, got, want)
	}
}

func TestAFailedCallExitsWithItsError(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	code, stdout, stderr := urdr(t, "--addr", addr, "parked", "nothing")
	if code != 1 || stdout != "" || !strings.Contains(stderr, `not_found: no reactor is named "nothing"`) {
		t.Errorf("exit code %d, stdout %q, stderr %q", code, stdout, stderr)
	}
}

func TestResumeSaysWhenNoReactorHasTheName(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	for name, want := range map[string]string{
		"nothing": `not_found: no reactor is named "nothing"`,
		"idle":    "failed_precondition: reactor idle is not paused",
	} {
		code, stdout, stderr := urdr(t, "--addr", addr, "resume", name)
		if code != 1 || stdout != "" || !strings.Contains(stderr, want) {
			t.Errorf("resume %s: exit code %d, stdout %q, stderr %q, want %q", name, code, stdout, stderr, want)
		}
	}
	code, stdout, stderr := urdr(t, "--addr", addr, "pause", "ledger")
	if code != 1 || stdout != "" || !strings.Contains(stderr, `not_found: no reactor is named "ledger"`) {
		t.Errorf("pause ledger: exit code %d, stdout %q, stderr %q", code, stdout, stderr)
	}
}

func TestAWrongCommandLineExitsWithUsage(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"handler-version", "mailer"},
		{"read", "account", "42", "--limit", "x"},
		{"-H", "no colon", "status"},
		{"read", "--limit", "4294967296", "account", "42"},
		{"-H", "Bad Name: v", "status"},
	} {
		code, stdout, stderr := urdr(t, args...)
		if code != 1 || !strings.Contains(stderr, "urdr: ") {
			t.Errorf("%q: exit code %d, stdout %q, stderr %q", args, code, stdout, stderr)
		}
	}
	for _, args := range [][]string{{}, {"help"}, {"-h"}} {
		if code, stdout, _ := urdr(t, args...); code != 0 || !slices.Contains(lines(stdout), "resume resumes a paused group") {
			t.Errorf("%q: exit code %d, stdout %q", args, code, stdout)
		}
	}
	for _, args := range [][]string{{"help", "read"}, {"read", "-h"}} {
		if code, stdout, _ := urdr(t, args...); code != 0 || !strings.Contains(stdout, "urdr read [options] stream-type stream-id") {
			t.Errorf("%q: exit code %d, stdout %q", args, code, stdout)
		}
	}
}

func TestAnUnknownCommandExitsWithUrfaveCLIsCode(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{"nothing"}, {"help", "nothing"}} {
		cmd := exec.Command(os.Args[0], args...)
		cmd.Env = append(os.Environ(), "URDR_TEST_MAIN=1")
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 3 || !strings.Contains(string(out), "No help topic for 'nothing'") {
			t.Errorf("%q: %v, output %q", args, err, out)
		}
	}
}

func TestArgumentsAfterDashDashAreNotFlags(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	addr := serve(t, f)
	code, _, stderr := urdr(t, "read", "--addr", addr, "--", "account", "-42")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	if r := f.readReqs[0]; r.GetStreamId() != "-42" {
		t.Errorf("stream id = %q, want -42", r.GetStreamId())
	}

	_, _, stderr = urdr(t, "read", "--addr", addr, "--limit", "2", "account", "it's 42")
	if want := `urdr: more events may follow: urdr read --after 2 --limit 2 -- account 'it'\''s 42'` + "\n"; stderr != want {
		t.Errorf("stderr = %q, want %q", stderr, want)
	}
}

func TestReadPrintsTheEventsTheServiceDecoded(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{unknown: true}
	addr := serve(t, f)
	code, stdout, stderr := urdr(t, "read", "account", "42", "--after", "3", "--limit", "3", "--addr", addr)
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := []string{
		"STREAM VERSION POSITION RECORDED_AT COMMAND ACTOR EVENT",
		`account-42 1 2:4 2026-10-18T01:02:03Z urdrtest.v1.OpenRequest alice {"opened":{"email":"a@example.com"}}`,
		`account-42 2 2:9 2026-10-18T01:02:03Z urdrtest.v1.DepositRequest - {"deposited":{"amount":"5"}}`,
		`account-42 3 2:11 2026-10-18T01:02:03Z - - type.googleapis.com/nothing.v1.Nothing (2 bytes)`,
	}
	if got := lines(stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("stdout =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if want := "urdr: more events may follow: urdr read --after 3 --limit 3 -- account 42\n"; stderr != want {
		t.Errorf("stderr = %q, want where the next page starts", stderr)
	}
	if r := f.readReqs[0]; r.GetAfter() != 3 || r.GetLimit() != 3 {
		t.Errorf("request = %v", r)
	}

	code, _, stderr = urdr(t, "read", "--newest", "--before", "9", "--limit", "3", "--addr", addr, "account", "42")
	if code != 0 || !strings.Contains(stderr, "urdr read --newest --before 3 --limit 3") {
		t.Errorf("--newest: exit code %d, stderr %q", code, stderr)
	}
	if r := f.readReqs[1]; !r.GetNewest() || r.GetBefore() != 9 {
		t.Errorf("request = %v, want the newest before 9", r)
	}
	// The next page keeps the range's other end.
	code, _, stderr = urdr(t, "read", "--after", "1", "--before", "9", "--limit", "3", "--addr", addr, "account", "42")
	if code != 0 || !strings.Contains(stderr, "urdr read --after 3 --before 9 --limit 3") {
		t.Errorf("--before: exit code %d, stderr %q", code, stderr)
	}
	code, _, stderr = urdr(t, "read", "--newest", "--after", "1", "--before", "9", "--limit", "3", "--addr", addr, "account", "42")
	if code != 0 || !strings.Contains(stderr, "urdr read --newest --before 3 --after 1 --limit 3") {
		t.Errorf("--newest --after: exit code %d, stderr %q", code, stderr)
	}
}

func TestReadPrintsJSONWithTheEventsDecoded(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{unknown: true})
	code, stdout, stderr := urdr(t, "--json", "--addr", addr, "read", "account", "42")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	var got struct {
		Events []struct {
			Event struct {
				Version string
				Event   map[string]any
			}
			Upcast bool
		}
	}
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatalf("%v in %s", err, stdout)
	}
	if len(got.Events) != 3 || got.Events[0].Event.Event["opened"] == nil || !got.Events[0].Upcast || got.Events[1].Event.Version != "2" ||
		got.Events[2].Event.Event["@type"] != "type.googleapis.com/nothing.v1.Nothing" {
		t.Errorf("stdout = %s", stdout)
	}
}

func TestEventPrintsOneEvent(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	addr := serve(t, f)
	code, stdout, stderr := urdr(t, "--addr", addr, "event", "2:4")
	if code != 0 || !strings.Contains(strings.Join(lines(stdout), ""), `account-42 1 2:4 2026-10-18T01:02:03Z urdrtest.v1.OpenRequest alice {"opened":{"email":"a@example.com"}}`) {
		t.Errorf("exit code %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	code, stdout, stderr = urdr(t, "--addr", addr, "--json", "event", "2:4")
	var got struct {
		Event struct{ Event struct{ Position string } }
	}
	if err := json.Unmarshal([]byte(stdout), &got); code != 0 || err != nil || got.Event.Event.Position != "2:4" {
		t.Errorf("--json: exit code %d, %v, stdout %q, stderr %q", code, err, stdout, stderr)
	}
	if f.calls[0] != "GetEvent 2:4" {
		t.Errorf("calls = %q", f.calls)
	}
}

func TestRequestsListsTheRequests(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	code, stdout, stderr := urdr(t, "--addr", addr, "requests")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := []string{
		"ID KIND NAME POSITION HANDLER_VERSION OPERATION STAGE ACTOR REQUESTED_AT ERROR",
		"2 skip_failed mailer 1:7 - omit-1 - ops 2026-10-18T01:02:03Z bad amount",
		"1 handler_version ledger - 0 - - - 2026-10-18T01:02:03Z -",
		"0 view_switch list - - s1 cut - 2026-10-18T01:02:03Z -",
	}
	if got := lines(stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("stdout =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestRequestsSelectsAPage(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	code, stdout, stderr := urdr(t, "--addr", addr, "requests", "--operation", "omit-1", "--before", "9", "--since", "2026-10-18T01:02:03Z", "--until", "2026-10-18T02:02:03Z")
	if got := lines(stdout); code != 0 || len(got) != 2 || got[1] != "--before 7" {
		t.Errorf("exit code %d: %q, %s", code, got, stderr)
	}
}

func TestStreamsListsTheStreamsOfAType(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	addr := serve(t, f)
	code, stdout, stderr := urdr(t, "--addr", addr, "streams", "--prefix", "4", "--limit", "2", "account")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := []string{
		"STREAM_ID VERSION UPDATED_AT",
		"41 3 2026-10-18T01:02:03Z",
		"42 b 1 2026-10-18T01:02:03Z",
	}
	if got := lines(stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("stdout =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if want := "urdr: more streams may follow: urdr streams --prefix 4 --after '42 b' --limit 2 -- account\n"; stderr != want {
		t.Errorf("stderr = %q, want where the next page starts", stderr)
	}
	// A page shorter than the limit is the last.
	if code, _, stderr := urdr(t, "--addr", addr, "streams", "--after", "40", "account"); code != 0 || stderr != "" {
		t.Errorf("exit code %d, stderr %q", code, stderr)
	}
	if want := []string{`ListStreams account "4" "" 2`, `ListStreams account "" "40" 100`}; !slices.Equal(f.calls, want) {
		t.Errorf("calls = %q, want %q", f.calls, want)
	}
}

func TestScheduledListsAndUnscheduleCancels(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	addr := serve(t, f)
	code, stdout, stderr := urdr(t, "--addr", addr, "scheduled", "urdrtest.v1.DepositRequest", "--reactor", "mailer", "--limit", "5")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := []string{
		"KEY OWNER TIMER_ID COMMAND DUE_AT NEXT_AT STATE ATTEMPTS ACTOR",
		"timer/bonus - bonus-1 urdrtest.v1.DepositRequest 2026-10-18T01:02:03Z 2026-10-18T01:02:03Z waiting 0 ops",
		"timer/remind mailer remind/42 urdrtest.v1.DepositRequest 2026-10-18T01:02:03Z 2026-10-18T01:02:03Z waiting 0 -",
		"timer/unpaid unpaid 42 urdrtest.v1.DepositRequest 2026-10-18T01:02:03Z 2026-10-18T01:02:03Z firing 2 -",
		"timer/old - old urdrtest.v1.DepositRequest 2026-10-18T01:02:03Z 2026-10-18T01:02:03Z waiting,held 0 ops",
	}
	if got := lines(stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("stdout =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	for args, out := range map[string]string{
		"scheduled --processing-id unpaid":         "KEY",
		"unschedule timer/bonus":                   "",
		"unschedule timer/unpaid --give-up":        "",
		"rebook timer/old --evidence ticket-7":     "timer/new",
		"rebook timer/decided --evidence ticket-8": "closed",
	} {
		code, stdout, stderr := urdr(t, append([]string{"--addr", addr}, strings.Fields(args)...)...)
		if code != 0 || !strings.HasPrefix(stdout, out) {
			t.Errorf("%s: exit code %d, %q, %s", args, code, stdout, stderr)
		}
	}
	if code, _, _ := urdr(t, "--addr", addr, "rebook", "timer/old"); code == 0 {
		t.Error("rebooked without evidence")
	}
	wantCalls := []string{
		"ListScheduledCommands urdrtest.v1.DepositRequest mailer  5", "ListScheduledCommands   unpaid 100",
		"CancelScheduledCommand timer/bonus false", "CancelScheduledCommand timer/unpaid true",
		"RebookScheduledCommand timer/old ticket-7", "RebookScheduledCommand timer/decided ticket-8",
	}
	slices.Sort(wantCalls)
	slices.Sort(f.calls)
	if !slices.Equal(f.calls, wantCalls) {
		t.Errorf("calls = %q, want %q", f.calls, wantCalls)
	}
}

func TestEvidenceShowsWhatCanBeRebooked(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	code, stdout, stderr := urdr(t, "--addr", serve(t, f), "evidence", "--after", "timer/a", "--limit", "5")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := []string{
		"KEY VERDICT HELD OWNER TIMER_ID COMMAND DETAIL",
		"timer/old unfired true - old urdrtest.v1.DepositRequest no attempt",
		"timer/ran fired false mailer remind urdrtest.v1.DepositRequest may have run",
	}
	if got := lines(stdout); !slices.Equal(got, want) {
		t.Errorf("stdout = %q, want %q", got, want)
	}
	if want := []string{`ReviewScheduledCommands "timer/a" 5`}; !slices.Equal(f.calls, want) {
		t.Errorf("calls = %q, want %q", f.calls, want)
	}
}

func TestWatchPrintsEachEventUntilTheServerEndsIt(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	addr := serve(t, f)
	code, stdout, stderr := urdr(t, "--addr", addr, "watch", "--latest", "3", "account", "other")
	if code != 1 || !strings.Contains(stderr, "the admin server ended the watch") {
		t.Errorf("exit code %d, stderr %q; want 1 and that the server ended the watch", code, stderr)
	}
	want := []string{
		"POSITION STREAM VERSION RECORDED_AT ACTOR EVENT",
		`2:4 account-42 1 2026-10-18T01:02:03Z alice {"opened":{"email":"a@example.com"}}`,
		`2:9 account-42 2 2026-10-18T01:02:03Z - {"deposited":{"amount":"5"}}`,
	}
	if got := lines(stdout); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("stdout =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	_, stdout, _ = urdr(t, "--addr", addr, "--json", "watch", "--cursor", "cur-4")
	if got := strings.Split(strings.TrimSpace(stdout), "\n"); len(got) != 2 || !strings.Contains(got[1], `"event":{"deposited":{"amount":"5"}}`) {
		t.Errorf("--json printed %q, want a JSON line per event", stdout)
	}
	if want := []string{`WatchEvents [account other] "" 3`, "ReadStream account 42", `WatchEvents [] "cur-4" 10`, "ReadStream account 42"}; !slices.Equal(f.calls, want) {
		t.Errorf("calls = %q, want %q", f.calls, want)
	}
}

func TestStatePrintsTheStateAtAVersion(t *testing.T) {
	t.Parallel()
	f := &fakeAdmin{}
	addr := serve(t, f)
	code, stdout, stderr := urdr(t, "--addr", addr, "state", "account", "42", "--version", "2")
	if code != 0 {
		t.Fatalf("exit code %d: %s", code, stderr)
	}
	want := "account-42 at version 2:\n{\n  \"Open\": true,\n  \"Balance\": 5\n}\n"
	if stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
	_, stdout, _ = urdr(t, "--addr", addr, "--json", "state", "account", "42")
	var got struct {
		Version  string
		State    map[string]any
		Previous map[string]any
	}
	// A uint64 as protojson writes it, as the other commands print it.
	if err := json.Unmarshal([]byte(stdout), &got); err != nil || got.Version != "2" || got.State["Balance"] != 5.0 || got.Previous["Balance"] != 2.0 {
		t.Errorf("--json printed %q (%v)", stdout, err)
	}
	if want := []string{"GetStreamState account 42 2", "GetStreamState account 42 0"}; !slices.Equal(f.calls, want) {
		t.Errorf("calls = %q, want %q", f.calls, want)
	}
}

func (f *fakeAdmin) ListPendingSends(ctx context.Context, r *urdrv1.ListPendingSendsRequest) (*urdrv1.ListPendingSendsResponse, error) {
	return urdrv1.ListPendingSendsResponse_builder{Sends: []*urdrv1.PendingSend{
		urdrv1.PendingSend_builder{Key: "fixed", Subscriber: "payment", ProcessingId: "transfer", Name: "fee", Position: "pos", Destination: "bank", Attempt: 2}.Build(),
		urdrv1.PendingSend_builder{Key: "renamed", Subscriber: "payment", ProcessingId: "transfer", HandlerName: "move", Name: "fee", EffectName: "cost", Position: "pos", Destination: "bank", Attempt: 1}.Build(),
	}}.Build(), nil
}

func TestPendingSendsList(t *testing.T) {
	t.Parallel()
	addr := serve(t, &fakeAdmin{})
	code, out, stderr := urdr(t, "--addr", addr, "pending-sends")
	if code != 0 || !strings.Contains(strings.Join(strings.Fields(out), " "), "fixed payment transfer fee pos bank 2") ||
		!strings.Contains(strings.Join(strings.Fields(out), " "), "renamed payment move (stored as transfer) cost (stored as fee) pos bank 1") {
		t.Fatalf("exit %d: %s %s", code, out, stderr)
	}
}
