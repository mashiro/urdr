package urdr_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/admin"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// standaloneClient serves admin.Standalone on the fixture's database,
// opened again as an application's command serving admin.Serve would,
// and returns its client.
func standaloneClient(t *testing.T, f *fixture, opts ...admin.Option) urdrv1connect.AdminServiceClient {
	t.Helper()
	srv := httptest.NewServer(admin.Standalone(f.another(), opts...))
	t.Cleanup(srv.Close)
	return urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
}

// awaitRecorded waits until Run recorded what the App registered.
func awaitRecorded(t *testing.T, client urdrv1connect.AdminServiceClient) *urdrv1.Application {
	t.Helper()
	var app *urdrv1.Application
	eventually(t, "the App's registrations are recorded", func() bool {
		res, err := client.GetApplication(awaitCtx(t), &urdrv1.GetApplicationRequest{})
		if err != nil {
			t.Fatal(err)
		}
		app = res.GetApplication()
		return len(app.GetStreamTypes()) > 0
	})
	return app
}

func TestStandaloneOperatesTheApplicationFromItsDatabase(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	u := &unlucky{}
	ledger := urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	urdr.On(ledger, f.accounts, u.project)
	f.migrate(t, ledgerTable)
	run(t, f.app)
	client := standaloneClient(t, f, admin.WithActor("ops"))

	app := awaitRecorded(t, client)
	if s := app.GetStreamTypes()[0]; s.GetName() != "account" || s.GetUnion() != "urdrtest.v1.AccountEvent" || !s.HasLastSeenAt() || !s.GetReadable() {
		t.Errorf("stream types = %v", app.GetStreamTypes())
	}
	if len(app.GetProjections()) != 2 || !app.GetProjections()[1].GetBackground() || !app.GetProjections()[1].GetRebuildable() {
		t.Errorf("projections = %v, want balances and the ledger", app.GetProjections())
	}

	last := deposits(t, f, 1, 13, 2)
	eventually(t, "the projection stops", func() bool { return ledger.Err() != nil })
	status, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if p := status.GetProjections()[0]; p.GetName() != "ledger" || !p.GetStopped() || p.GetBehind() != 2 {
		t.Errorf("status = %v, want the ledger stopped 2 behind", status)
	}
	failing := status.GetProjections()[0].GetFailing()

	got, err := client.GetEvent(ctx, urdrv1.GetEventRequest_builder{Position: last.Position}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if got.GetEvent().GetEvent().GetVersion() != 3 {
		t.Errorf("event = %v, want version 3", got)
	}
	wantJSON(t, got.GetEvent(), `{"deposited": {"amount": "2"}}`, false)
	page, err := client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "account", StreamId: "1", Newest: true, Limit: 1}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if len(page.GetEvents()) != 1 || page.GetEvents()[0].GetEvent().GetPosition() != last.Position {
		t.Errorf("page = %v, want the last event", page)
	}
	_, err = client.ReadStream(ctx, urdrv1.ReadStreamRequest_builder{StreamType: "secret", StreamId: "1"}.Build())
	wantCode(t, err, connect.CodeNotFound)
	streams, err := client.ListStreams(ctx, urdrv1.ListStreamsRequest_builder{StreamType: "account"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if st := streams.GetStreams(); len(st) != 1 || st[0].GetStreamId() != "1" || st[0].GetVersion() != last.Version {
		t.Errorf("streams = %v, want account 1 at version %d", streams, last.Version)
	}
	_, err = client.ListStreams(ctx, urdrv1.ListStreamsRequest_builder{StreamType: "secret"}.Build())
	wantCode(t, err, connect.CodeNotFound)

	if _, err := client.SkipFailedEvent(ctx, urdrv1.SkipFailedEventRequest_builder{Name: "ledger"}.Build()); err != nil {
		t.Fatal(err)
	}
	list, err := client.ListRequests(ctx, urdrv1.ListRequestsRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if rs := list.GetRequests(); len(rs) != 1 || rs[0].GetKind() != urdrv1.RequestKind_REQUEST_KIND_SKIP_FAILED || rs[0].GetActor() != "ops" ||
		failing == 0 || rs[0].GetPosition() != failing || rs[0].GetState() != urdrv1.RequestState_REQUEST_STATE_SUCCEEDED {
		t.Errorf("requests = %v, want the skip by ops", rs)
	}
	// The app learns of a skip in another process from the database.
	eventually(t, "the projection resumes", func() bool { return ledger.Err() == nil })
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	_, err = client.ResumeProjection(ctx, urdrv1.ResumeProjectionRequest_builder{Name: "ledger"}.Build())
	wantCode(t, err, connect.CodeFailedPrecondition)

	u.fixed.Store(true)
	rebuilt, err := client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "ledger"}.Build())
	if err != nil {
		t.Fatal(err)
	}
	wantSucceeded(t, client, rebuilt.GetRequestId())
	if err := ledger.Await(ctx, last.Position); err != nil {
		t.Fatal(err)
	}
	if got := ledgerRows(t, f.db); got != 3 {
		t.Errorf("ledger rows = %d, want 3", got)
	}
	r, err := client.GetRequest(ctx, urdrv1.GetRequestRequest_builder{Id: rebuilt.GetRequestId()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if r.GetRequest().GetActor() != "ops" {
		t.Errorf("request = %v, want it requested by ops", r)
	}
}

func TestStandaloneReadOnlyRefusesChanges(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	f.migrate(t, ledgerTable)
	run(t, f.app)
	client := standaloneClient(t, f, admin.WithReadOnly())
	awaitRecorded(t, client)

	if _, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{}); err != nil {
		t.Errorf("GetStatus = %v", err)
	}

	// Every RPC is listed, so that a new one has to be classified.
	changes := map[protoreflect.Name]bool{
		"GetApplication":         false,
		"GetStatus":              false,
		"GetActivity":            false,
		"RebuildProjection":      true,
		"ResumeProjection":       true,
		"SkipFailedEvent":        true,
		"ListSkippedEvents":      false,
		"RetrySkippedEvent":      true,
		"ListRequests":           false,
		"GetRequest":             false,
		"CancelRequest":          true,
		"ListStreams":            false,
		"ReadStream":             false,
		"GetEvent":               false,
		"GetStreamState":         false,
		"WatchEvents":            false,
		"ListScheduledCommands":  false,
		"CancelScheduledCommand": true,
	}
	srv := httptest.NewServer(admin.Standalone(f.another(), admin.WithReadOnly()))
	t.Cleanup(srv.Close)
	methods := urdrv1.File_urdr_v1_admin_proto.Services().ByName("AdminService").Methods()
	for i := range methods.Len() {
		m := methods.Get(i)
		change, ok := changes[m.Name()]
		if !ok {
			t.Errorf("%s is not classified as a change or not", m.Name())
			continue
		}
		res, err := srv.Client().Post(srv.URL+"/urdr.v1.AdminService/"+string(m.Name()), "application/json", strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		_ = res.Body.Close()
		if refused := strings.Contains(string(body), "the admin server is read-only"); refused != change {
			t.Errorf("%s: refused %v, want %v (status %d: %s)", m.Name(), refused, change, res.StatusCode, body)
		}
	}
}

func TestStandaloneAnswersOnlyTheHostsItAllows(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	for _, tc := range []struct {
		name    string
		opts    []admin.Option
		allowed []string
		refused []string
	}{
		{"by default", nil, []string{"localhost:8090", "127.0.0.1:8090", "[::1]:8090"}, []string{"attacker.example:8090", "admin.internal"}},
		{"WithHosts", []admin.Option{admin.WithHosts("admin.internal")}, []string{"admin.internal", "Admin.Internal:8090", "localhost:8090", "10.0.0.5:8090", "[fd00::1]:8090"}, []string{"attacker.example:8090"}},
		{"WithOnlyHosts", []admin.Option{admin.WithOnlyHosts("admin.internal")}, []string{"admin.internal:8090"}, []string{"localhost:8090", "127.0.0.1:8090", "10.0.0.5:8090", "[::1]:8090", "attacker.example:8090"}},
	} {
		srv := httptest.NewServer(admin.Standalone(f.another(), tc.opts...))
		t.Cleanup(srv.Close)
		status := func(host string) int {
			req, err := http.NewRequest(http.MethodPost, srv.URL+urdrv1connect.AdminServiceGetStatusProcedure, strings.NewReader("{}"))
			if err != nil {
				t.Fatal(err)
			}
			req.Host = host
			req.Header.Set("Content-Type", "application/json")
			res, err := srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = res.Body.Close()
			return res.StatusCode
		}
		for _, host := range tc.allowed {
			if got := status(host); got != http.StatusOK {
				t.Errorf("%s: Host %s: status %d, want 200", tc.name, host, got)
			}
		}
		for _, host := range tc.refused {
			if got := status(host); got != http.StatusForbidden {
				t.Errorf("%s: Host %s: status %d, want 403", tc.name, host, got)
			}
		}
	}
}

func TestStandalonePanicsWhenItWouldAnswerNoHost(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	defer func() {
		if recover() == nil {
			t.Error("Standalone(WithOnlyHosts()) did not panic")
		}
	}()
	admin.Standalone(f.another(), admin.WithOnlyHosts())
}

func TestStandaloneForgetsWhatNoProcessRecordsAnyMore(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	urdr.NewBackground(f.app, "ledger", urdr.WithReset(resetLedger))
	f.migrate(t, ledgerTable)
	run(t, f.app)
	client := standaloneClient(t, f)
	awaitRecorded(t, client)

	// As if a deploy renamed old_ledger two hours ago, and a process
	// running recent_ledger stopped half an hour ago.
	for name, ago := range map[string]time.Duration{"old_ledger": 2 * time.Hour, "recent_ledger": 30 * time.Minute} {
		data, err := proto.Marshal(urdrv1.Projection_builder{Name: name, Background: true, Rebuildable: true}.Build())
		if err != nil {
			t.Fatal(err)
		}
		insert := `INSERT INTO urdr_registry (kind, name, digest, data, version, first_seen_at, last_seen_at)
			VALUES ('projection', $1, 'old', $2, '', now() - $3 * interval '1 second', now() - $3 * interval '1 second')`
		args := []any{name, data, int64(ago / time.Second)}
		if microTimes() {
			insert = `INSERT INTO urdr_registry (kind, name, digest, data, version, first_seen_at, last_seen_at) VALUES ('projection', $1, 'old', $2, '', $3, $3)`
			args = []any{name, data, time.Now().Add(-ago).UnixMicro()}
		}
		if _, err := f.db.ExecContext(ctx, insert, args...); err != nil {
			t.Fatal(err)
		}
	}

	status, err := client.GetStatus(ctx, &urdrv1.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, p := range status.GetProjections() {
		names = append(names, p.GetName())
	}
	if slices.Sort(names); !slices.Equal(names, []string{"ledger", "recent_ledger"}) {
		t.Errorf("projections in status = %v, want ledger and recent_ledger", names)
	}
	_, err = client.RebuildProjection(ctx, urdrv1.RebuildProjectionRequest_builder{Name: "old_ledger"}.Build())
	wantCode(t, err, connect.CodeNotFound)
}
