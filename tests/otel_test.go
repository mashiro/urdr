package urdr_test

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/mashiro/urdr"
	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/otel"
	"github.com/mashiro/urdr/store/postgres/postgrestest"
)

// newApp returns a migrated App extended with otel's options.
func newApp(t *testing.T, opts ...otel.Option) *urdr.App {
	t.Helper()
	app := urdr.New(postgrestest.Open(t), urdr.WithExtensions(otel.New(opts...)))
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return app
}

// getStatus calls AdminService.GetStatus through the App's AdminHandler.
func getStatus(t *testing.T, app *urdr.App) {
	t.Helper()
	srv := httptest.NewServer(app.AdminHandler())
	t.Cleanup(srv.Close)
	admin := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(srv.Client(), srv.URL)))
	if _, err := admin.GetStatus(t.Context(), &urdrv1.GetStatusRequest{}); err != nil {
		t.Fatal(err)
	}
}

func spanEnded(spans *tracetest.SpanRecorder, name string) bool {
	for _, s := range spans.Ended() {
		if s.Name() == name {
			return true
		}
	}
	return false
}

func TestEachRPCIsTraced(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	app := newApp(t, otel.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))))
	getStatus(t, app)
	if !spanEnded(spans, "urdr.v1.AdminService/GetStatus") {
		t.Error("the RPC was not traced")
	}
}

func TestWithoutRPCsTheRPCsAreNotTraced(t *testing.T) {
	t.Parallel()
	spans := tracetest.NewSpanRecorder()
	app := newApp(t, otel.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))), otel.WithoutRPCs())
	getStatus(t, app)
	if spanEnded(spans, "urdr.v1.AdminService/GetStatus") {
		t.Error("the RPC was traced")
	}
}

// logRecorder is a log processor keeping the records' bodies.
type logRecorder struct {
	mu     sync.Mutex
	bodies []string
}

func (r *logRecorder) OnEmit(_ context.Context, rec *sdklog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bodies = append(r.bodies, rec.Body().AsString())
	return nil
}

func (r *logRecorder) Enabled(context.Context, sdklog.EnabledParameters) bool { return true }
func (r *logRecorder) Shutdown(context.Context) error                         { return nil }
func (r *logRecorder) ForceFlush(context.Context) error                       { return nil }

func (r *logRecorder) logged(body string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, b := range r.bodies {
		if b == body {
			return true
		}
	}
	return false
}

// noExporters turns every signal the extension would export off. Tests
// using it change the process's environment and slog's default, so they do
// not run in parallel.
func noExporters(t *testing.T) {
	t.Setenv("OTEL_TRACES_EXPORTER", "none")
	t.Setenv("OTEL_METRICS_EXPORTER", "none")
	t.Setenv("OTEL_LOGS_EXPORTER", "none")
}

func TestSlogRecordsAreSentUntilTheExtensionStops(t *testing.T) {
	noExporters(t)
	logs := &logRecorder{}
	app := newApp(t, otel.WithLoggerProvider(sdklog.NewLoggerProvider(sdklog.WithProcessor(logs))))
	before := slog.Default()

	stop, err := app.StartExtensions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	slog.Info("while started")
	if err := stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	slog.Info("after stopping")

	if !logs.logged("while started") {
		t.Error("a record logged while started was not sent")
	}
	if logs.logged("after stopping") {
		t.Error("a record logged after stopping was sent")
	}
	if slog.Default() != before {
		t.Error("stopping did not restore slog's default")
	}
}

func TestNothingIsSetUpWhenTheSDKIsDisabled(t *testing.T) {
	noExporters(t)
	t.Setenv("OTEL_SDK_DISABLED", "true")
	app := newApp(t, otel.WithLoggerProvider(sdklog.NewLoggerProvider(sdklog.WithProcessor(&logRecorder{}))))
	before := slog.Default()

	stop, err := app.StartExtensions(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stop(t.Context()) }()
	if slog.Default() != before {
		t.Error("slog's default changed")
	}
}

func TestStartingFailsOnAnUnknownExporter(t *testing.T) {
	noExporters(t)
	t.Setenv("OTEL_TRACES_EXPORTER", "carrier-pigeon")
	if _, err := newApp(t).StartExtensions(t.Context()); err == nil {
		t.Error("StartExtensions with an unknown exporter returned nil")
	}
}

// A process without an App, such as a gateway that only routes requests,
// sets up the same telemetry with Start.
func TestStartSetsUpTelemetryWithoutAnApp(t *testing.T) {
	noExporters(t)
	logs := &logRecorder{}
	before := slog.Default()
	stop, err := otel.Start(t.Context(), otel.WithServiceName("gateway"),
		otel.WithLoggerProvider(sdklog.NewLoggerProvider(sdklog.WithProcessor(logs))))
	if err != nil {
		t.Fatal(err)
	}
	slog.Info("routed")
	if err := stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !logs.logged("routed") || slog.Default() != before {
		t.Errorf("sent = %v, slog restored = %v; want both", logs.logged("routed"), slog.Default() == before)
	}
}
