package urdr_test

import (
	"context"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
	"github.com/mashiro/urdr/urdrtest"
)

// troubledCell reports what an operator has to tell apart.
type troubledCell struct {
	urdr.Cell
	since time.Time
}

func (c troubledCell) SubscriberProgress(ctx context.Context, names []string) ([]urdr.Progress, error) {
	ps, err := c.Cell.SubscriberProgress(ctx, names)
	for i := range ps {
		ps[i].Outstanding = urdr.Outstanding{Oldest: "secret-position", OldestAt: c.since, FullShards: 2, FullSince: c.since,
			Waiting: 3, WaitingSince: c.since, UnknownSends: 4, UnknownSince: c.since, OperatorSkips: 5, Frozen: true}
	}
	return ps, err
}

func (c troubledCell) ReadAudit(context.Context, *v.ReadAuditRequest) (*v.ReadAuditResponse, error) {
	at := timestamppb.New(c.since)
	return v.ReadAuditResponse_builder{Audit: v.AuditStatus_builder{State: v.AuditStatus_STATE_STALE, SucceededAt: at, ExpiresAt: at}.Build()}.Build(), nil
}

func (c troubledCell) ReadOperations(context.Context, *v.ReadOperationsRequest) (*v.ReadOperationsResponse, error) {
	at := func(ago time.Duration) *timestamppb.Timestamp { return timestamppb.New(c.since.Add(-ago)) }
	omission := func(id string, ago time.Duration) *v.ViewOmission {
		return v.ViewOmission_builder{OperationId: id, View: "list", Stage: v.ViewOmission_STAGE_RESERVED, BegunAt: at(ago)}.Build()
	}
	return v.ReadOperationsResponse_builder{
		ViewSwitch: v.ViewSwitch_builder{Id: "secret-switch", Number: 7, View: "list", Stage: v.ViewSwitch_STAGE_PREPARED, BegunAt: at(0)}.Build(),
		Omissions:  []*v.ViewOmission{omission("secret-1", time.Hour), omission("secret-2", 0)},
		Erasures: []*v.StreamErasure{v.StreamErasure_builder{OperationId: "secret-3", StreamType: "account", StreamId: "secret-stream",
			Stage: v.StreamErasure_STAGE_DECIDED, BegunAt: at(2 * time.Hour)}.Build()},
	}.Build(), nil
}

func TestStatusTellsWhatIsUnresolved(t *testing.T) {
	since := time.Now().Add(-time.Minute).Truncate(time.Microsecond).UTC()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	cell := urdrtest.NewCluster()
	for j := range cell.Shards() {
		if err := cellstate.Apply(t.Context(), cell, j, cellstate.Put(cellstate.TimerLedgerKey, cellstate.TimerLedgerMark{Ledger: "secret-ledger"}, 0)); err != nil {
			t.Fatal(err)
		}
	}
	app := urdr.New(troubledCell{cell, since}, urdr.WithExtensions(func(x *urdr.Extender) { x.MeterProvider(mp) }))
	reacting.NewRelay(app, "mail")
	if err := app.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}

	st, err := ops.ReadStatus(t.Context(), app)
	if err != nil {
		t.Fatal(err)
	}
	if want := (ops.Audit{State: ops.AuditStale, SucceededAt: since, ExpiresAt: since}); st.Audit != want {
		t.Errorf("audit = %+v, want %+v", st.Audit, want)
	}
	operations := []ops.Operation{
		{Kind: ops.OperationStreamErasure, ID: "secret-3", Stage: ops.StageDecided, StreamType: "account", StreamID: "secret-stream", BegunAt: since.Add(-2 * time.Hour)},
		{Kind: ops.OperationViewOmission, ID: "secret-1", Stage: ops.StageReserved, View: "list", BegunAt: since.Add(-time.Hour)},
		{Kind: ops.OperationViewSwitch, ID: "secret-switch", Stage: ops.StagePrepared, Number: 7, View: "list", BegunAt: since},
		{Kind: ops.OperationViewOmission, ID: "secret-2", Stage: ops.StageReserved, View: "list", BegunAt: since},
	}
	if !reflect.DeepEqual(st.Operations, operations) {
		t.Errorf("operations = %+v, want %+v", st.Operations, operations)
	}
	admin := httptest.NewServer(app.AdminHandler())
	defer admin.Close()
	ops := urdrv1connect.NewAdminServiceClient(connect.NewClient(connecthttp.NewTransport(admin.Client(), admin.URL)))
	res, err := ops.GetStatus(t.Context(), &v.GetStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetAudit().GetState() != v.AuditStatus_STATE_STALE || len(res.GetOperations()) != 4 || res.GetOperations()[2].GetNumber() != 7 ||
		len(res.GetReactors()) != 1 || res.GetReactors()[0].GetOperatorSkips() != 5 || res.GetReactors()[0].GetOldest() != "secret-position" {
		t.Errorf("the admin server has %v", res)
	}

	urdrtest.Run(t, app)
	seen := map[string]float64{}
	deadline := time.Now().Add(5 * time.Second)
	for len(seen) == 0 && time.Now().Before(deadline) {
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(t.Context(), &rm); err != nil {
			t.Fatal(err)
		}
		observe(t, rm, seen)
	}
	for name, want := range map[string]float64{
		"urdr.parked.full{urdr.reactor=mail}":                                              2,
		"urdr.waiting{urdr.reactor=mail}":                                                  3,
		"urdr.sends.unknown{urdr.reactor=mail}":                                            4,
		"urdr.operator.skips{urdr.reactor=mail}":                                           5,
		"urdr.frozen{urdr.reactor=mail}":                                                   1,
		"urdr.ledger{urdr.ledger.kind=timers,urdr.ledger.state=required}":                  1,
		"urdr.audit{urdr.audit.state=fresh}":                                               0,
		"urdr.audit{urdr.audit.state=stale}":                                               1,
		"urdr.audit{urdr.audit.state=damaged}":                                             0,
		"urdr.operations{urdr.operation.kind=view_omission,urdr.operation.stage=reserved}": 2,
		"urdr.operations{urdr.operation.kind=view_switch,urdr.operation.stage=prepared}":   1,
		"urdr.operations{urdr.operation.kind=stream_erasure,urdr.operation.stage=decided}": 1,
	} {
		if got, ok := seen[name]; !ok || got != want {
			t.Errorf("%s = %v, %v; want %v", name, got, ok, want)
		}
	}
	for name, least := range map[string]float64{
		"urdr.parked.full.duration{urdr.reactor=mail}":   60,
		"urdr.waiting.duration{urdr.reactor=mail}":       60,
		"urdr.sends.unknown.duration{urdr.reactor=mail}": 60,
		"urdr.audit.age{}": 60,
		"urdr.operations.duration{urdr.operation.kind=view_omission,urdr.operation.stage=reserved}": 3660,
	} {
		if got := seen[name]; got < least || got > least+60 {
			t.Errorf("%s = %v, want about %v", name, got, least)
		}
	}
	for name := range seen {
		if strings.Contains(name, "secret") || strings.Contains(name, "list") {
			t.Errorf("a label has a value of the application: %s", name)
		}
	}
}

// observe collects the numbers of every urdr gauge and counter by name and
// labels, without the source.
func observe(t *testing.T, rm metricdata.ResourceMetrics, seen map[string]float64) {
	t.Helper()
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Gauge[int64]:
				for _, dp := range data.DataPoints {
					seen[m.Name+labels(dp.Attributes.ToSlice())] = float64(dp.Value)
				}
			case metricdata.Sum[int64]:
				for _, dp := range data.DataPoints {
					seen[m.Name+labels(dp.Attributes.ToSlice())] = float64(dp.Value)
				}
			case metricdata.Gauge[float64]:
				for _, dp := range data.DataPoints {
					seen[m.Name+labels(dp.Attributes.ToSlice())] = dp.Value
				}
			}
		}
	}
}

func labels(kvs []attribute.KeyValue) string {
	var out []string
	for _, kv := range kvs {
		if kv.Key != "urdr.source" {
			out = append(out, string(kv.Key)+"="+kv.Value.String())
		}
	}
	return "{" + strings.Join(out, ",") + "}"
}
