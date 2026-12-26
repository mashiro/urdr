package urdr

import (
	"context"
	"io"
	"net/http"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellepoch"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/logposition"
)

// Cell owns one event log, its command outcomes and subscriber progress.
// All methods support concurrent use.
type Cell interface {
	io.Closer
	urdrv1connect.ClusterServiceClient
	// Check verifies connectivity, health and the binding to the original source and epoch.
	Check(context.Context) error
	// SubscriberProgress reads the progress of all named subscribers at one
	// time, in the order of the names.
	SubscriberProgress(context.Context, []string) ([]Progress, error)
	CellSetup
	CellSubscribers
	CellInspect
	CellState
	CellAtomic
	CellEmission
}

// CellSetup initializes storage and interprets event positions, which are
// opaque to applications. Only Migrate may perform I/O.
//
// A position is an encoded store.Position. A storage gives the events of a
// shard keys that increase byte by byte in the order of the log. The keys need
// not have one length or follow each other without gaps. store.MaxKey limits
// their length.
type CellSetup interface {
	Migrate(context.Context) error
	// Shards returns the number of shards, from 1 to store.MaxShards.
	Shards() int
	// Epoch names the history of the log since its last restore from a backup.
	// The position of a new event has it. It has no order.
	Epoch() string
	// ShardOf returns the shard of a position. It refuses one that is
	// damaged, of another source, on a shard the log does not have, or of an
	// event that a restore removed. Whether the key is one the storage issued
	// is checked where the position is used.
	ShardOf(position string) (int, error)
	// ComparePositions returns -1, 0 or 1 for positions on the same shard.
	// Unrelated or invalid positions return ok=false.
	ComparePositions(a, b string) (cmp int, ok bool)
	// PositionInfo describes the log to clients of cluster.Handler.
	PositionInfo() *v.PositionInfo
}

// CellSubscribers registers subscribers, controls new grants and keeps the
// failed and skipped events.
type CellSubscribers interface {
	urdrv1connect.CellSubscribersServiceClient
}

// CellInspect reads events, stream heads and activity for operators.
type CellInspect interface {
	urdrv1connect.CellInspectServiceClient
}

// CellAtomic writes one or two streams and their unique claims together.
type CellAtomic interface {
	urdrv1connect.CellAtomicServiceClient
}

// CellEmission controls which events writers may store. The Cell checks each
// write against its contract in the transaction that commits it.
type CellEmission interface {
	urdrv1connect.CellEmissionServiceClient
}

// CellState stores versioned steps, timers and operator state.
type CellState interface {
	urdrv1connect.CellStateServiceClient
}

// AnyVersion permits an unconditional state write.
const AnyVersion int64 = -1

type httpCell struct {
	CellState
	CellAtomic
	CellEmission
	CellInspect
	CellSubscribers
	urdrv1connect.ClusterServiceClient
	logposition.Log
	sourceKey string
	info      urdrv1connect.CellInfoServiceClient
	endpoint  string
	client    *http.Client
}

// Connect reads the configuration of a cell served by cluster.Handler.
// Supply an HTTP client with the endpoint's TLS and authentication settings.
// A nil client selects http.DefaultClient. The caller owns the client.
func Connect(ctx context.Context, endpoint string, client *http.Client) (Cell, error) {
	if client == nil {
		client = http.DefaultClient
	}
	endpoint = strings.TrimRight(endpoint, "/")
	transport := connecthttp.NewTransport(client, endpoint)
	desc, err := describeCell(ctx, urdrv1connect.NewCellInfoServiceClient(connect.NewClient(transport, cellVerdicts)))
	if err != nil {
		return nil, err
	}
	log, err := logposition.Parse(desc.GetPositions())
	if err != nil {
		return nil, err
	}
	key := cellepoch.SourceKey(desc.GetPositions().GetSource())
	rpc := connect.NewClient(transport, cellVerdicts, cellepoch.Send(log.Epoch(), key))
	return &httpCell{sourceKey: key,
		CellAtomic:           urdrv1connect.NewCellAtomicServiceClient(rpc),
		CellEmission:         urdrv1connect.NewCellEmissionServiceClient(rpc),
		CellState:            urdrv1connect.NewCellStateServiceClient(rpc),
		CellInspect:          urdrv1connect.NewCellInspectServiceClient(rpc),
		CellSubscribers:      urdrv1connect.NewCellSubscribersServiceClient(rpc),
		ClusterServiceClient: urdrv1connect.NewClusterServiceClient(rpc),
		Log:                  log, info: urdrv1connect.NewCellInfoServiceClient(rpc), endpoint: endpoint, client: client,
	}, nil
}

func describeCell(ctx context.Context, info urdrv1connect.CellInfoServiceClient) (*v.DescribeCellResponse, error) {
	desc, err := info.DescribeCell(ctx, &v.DescribeCellRequest{})
	if err != nil {
		return nil, err
	}
	if !desc.GetSupportsParkedStreams() {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "upgrade the Cell server to support parked streams")
	}
	return desc, nil
}

// Close leaves the caller-owned HTTP client open.
func (*httpCell) Close() error { return nil }

func (c *httpCell) Check(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.endpoint+"/readyz", nil)
	if err != nil {
		return err
	}
	cellepoch.SetHeader(req.Header, c.Epoch(), c.sourceKey)
	resp, err := c.client.Do(req)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, "storage endpoint unavailable")
	}
	_ = resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case cellepoch.StatusSourceMismatch:
		return cellatomic.SourceMismatch()
	case cellepoch.StatusRestored:
		return cellatomic.Restored()
	}
	return connect.NewError(connect.CodeUnavailable, "storage endpoint not ready")
}

func (c *httpCell) Migrate(ctx context.Context) error {
	desc, err := describeCell(ctx, c.info)
	if err != nil {
		return err
	}
	if !proto.Equal(c.PositionInfo(), desc.GetPositions()) {
		return connect.NewError(connect.CodeFailedPrecondition, "cell configuration changed")
	}
	return c.Check(ctx)
}

// Ack keeps the full-grant ID off the wire unless the whole grant was handled.
// A rolling deployment can route this call to an older server after discovery.
func (c *httpCell) Ack(ctx context.Context, req *v.AckRequest) (*v.AckResponse, error) {
	if req.GetThroughPosition() != "" || len(req.GetPark()) > 0 || req.HasBlocked() {
		req = proto.CloneOf(req)
		req.SetPrefixGrantId(req.GetGrantId())
		req.SetGrantId("")
	}
	return c.ClusterServiceClient.Ack(ctx, req)
}

// CommitDecision keeps the command ID of a prepared request and of an effect off
// the wire, as Ack does the grant ID. A server that does not know them would
// decide the request after its time, or the effect again on another stream. It
// then refuses them for the missing ID instead.
func (c *httpCell) CommitDecision(ctx context.Context, req *v.CommitDecisionRequest) (*v.CommitDecisionResponse, error) {
	return c.ClusterServiceClient.CommitDecision(ctx, sentGuarded(req))
}

// CommitAtomic is as CommitDecision for its first decision, which has the
// command ID.
func (c *httpCell) CommitAtomic(ctx context.Context, req *v.CommitAtomicRequest) (*v.CommitAtomicResponse, error) {
	if ds := req.GetDecisions(); len(ds) > 0 && guardedCommit(ds[0]) {
		req = proto.CloneOf(req)
		hideCommandID(req.GetDecisions()[0])
	}
	return c.CellAtomic.CommitAtomic(ctx, req)
}

func guardedCommit(req *v.CommitDecisionRequest) bool { return req.GetPrepared() || req.HasEffect() }

func sentGuarded(req *v.CommitDecisionRequest) *v.CommitDecisionRequest {
	if !guardedCommit(req) {
		return req
	}
	req = proto.CloneOf(req)
	hideCommandID(req)
	return req
}

func hideCommandID(req *v.CommitDecisionRequest) {
	req.SetGuardedCommandId(req.GetCommandId())
	req.SetCommandId("")
}

func (c *httpCell) SubscriberProgress(ctx context.Context, names []string) ([]Progress, error) {
	resp, err := c.info.ReadSubscriberProgress(ctx, v.ReadSubscriberProgressRequest_builder{Subscribers: names}.Build())
	if err != nil {
		return nil, err
	}
	out := make([]Progress, len(resp.GetSubscribers()))
	for i, s := range resp.GetSubscribers() {
		p := s.GetProgress()
		item := Progress{Source: s.GetSource(), Name: p.GetName(), TotalEvents: p.GetTotalEvents(), Behind: p.GetBehind(), Lag: p.GetLag().AsDuration(), Parked: int(p.GetParked()), Stopped: p.GetStopped(), Failing: p.GetFailing(), Paused: p.GetPaused(), HandlerVersion: p.GetHandlerVersion(), Outstanding: Outstanding(cellstate.StandingOf(p))}
		if p.HasSince() {
			item.Since = p.GetSince().AsTime()
		}
		if p.HasUpdatedAt() {
			item.UpdatedAt = p.GetUpdatedAt().AsTime()
		}
		if s.GetErrorCode() != 0 {
			item.Err = connect.NewError(connect.Code(s.GetErrorCode()), p.GetError())
		}
		out[i] = item
	}
	return out, nil
}

// Errors from the trusted cell are part of the application's RPC contract.
func cellVerdicts(next connect.ClientFunc) connect.ClientFunc {
	return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
		stream, err := next(ctx, spec)
		if err != nil {
			return nil, localVerdict(err)
		}
		return verdictStream{stream}, nil
	}
}

type verdictStream struct{ connect.ClientStream }

func (s verdictStream) Receive(msg any) error { return localVerdict(s.ClientStream.Receive(msg)) }
