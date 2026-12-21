package urdr

import (
	"context"
	"io"
	"net/http"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/logposition"
)

// Cell owns one event log, its command outcomes and subscriber progress.
// All methods support concurrent use.
type Cell interface {
	io.Closer
	urdrv1connect.ClusterServiceClient
	StreamTypes() []string
	Check(context.Context) error
	SubscriberProgress(context.Context, []string) ([]Progress, error)
	CellSetup
	CellSubscribers
	CellInspect
	CellState
	CellAtomic
}

// CellSetup initializes storage and interprets opaque event positions.
// Only Migrate may perform I/O.
type CellSetup interface {
	Migrate(context.Context) error
	Shards() int
	ShardOf(position string) (int, error)
	// ComparePositions returns -1, 0 or 1 for positions on the same shard.
	// Unrelated or invalid positions return ok=false.
	ComparePositions(a, b string) (cmp int, ok bool)
	// PositionInfo describes the log to clients of cluster.Handler.
	PositionInfo() *v.PositionInfo
}

// CellSubscribers registers subscribers and controls new grants.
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

// CellState stores versioned steps, skips, timers and operator state.
type CellState interface {
	urdrv1connect.CellStateServiceClient
}

// AnyVersion permits an unconditional state write.
const AnyVersion int64 = -1

type httpCell struct {
	CellState
	CellAtomic
	CellInspect
	CellSubscribers
	urdrv1connect.ClusterServiceClient
	logposition.Log
	info     urdrv1connect.CellInfoServiceClient
	types    []string
	endpoint string
	client   *http.Client
}

// Connect reads the configuration of a cell served by cluster.Handler.
// Supply an HTTP client with the endpoint's TLS and authentication settings.
// A nil client selects http.DefaultClient. The caller owns the client.
func Connect(ctx context.Context, endpoint string, client *http.Client) (Cell, error) {
	if client == nil {
		client = http.DefaultClient
	}
	endpoint = strings.TrimRight(endpoint, "/")
	rpc := connect.NewClient(connecthttp.NewTransport(client, endpoint), cellVerdicts)
	info := urdrv1connect.NewCellInfoServiceClient(rpc)
	desc, err := describeCell(ctx, info)
	if err != nil {
		return nil, err
	}
	log, err := logposition.Parse(desc.GetPositions())
	if err != nil {
		return nil, err
	}
	types := slices.Clone(desc.GetStreamTypes())
	slices.Sort(types)
	if len(types) == 0 || types[0] == "" || len(slices.Compact(types)) != len(types) {
		return nil, connect.NewError(connect.CodeDataLoss, "invalid cell stream types")
	}
	return &httpCell{
		CellAtomic:           urdrv1connect.NewCellAtomicServiceClient(rpc),
		CellState:            urdrv1connect.NewCellStateServiceClient(rpc),
		CellInspect:          urdrv1connect.NewCellInspectServiceClient(rpc),
		CellSubscribers:      urdrv1connect.NewCellSubscribersServiceClient(rpc),
		ClusterServiceClient: urdrv1connect.NewClusterServiceClient(rpc),
		Log:                  log, info: info, types: types, endpoint: endpoint, client: client,
	}, nil
}

func describeCell(ctx context.Context, info urdrv1connect.CellInfoServiceClient) (*v.DescribeCellResponse, error) {
	desc, err := info.DescribeCell(ctx, &v.DescribeCellRequest{})
	if err != nil {
		return nil, err
	}
	if !desc.GetSupportsAckPrefix() {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "upgrade the Cell server to support prefix acknowledgements")
	}
	return desc, nil
}

// Close leaves the caller-owned HTTP client open.
func (*httpCell) Close() error { return nil }

func (c *httpCell) StreamTypes() []string           { return slices.Clone(c.types) }
func (c *httpCell) Check(ctx context.Context) error { return checkEndpoint(ctx, c.client, c.endpoint) }

func (c *httpCell) Migrate(ctx context.Context) error {
	desc, err := describeCell(ctx, c.info)
	if err != nil {
		return err
	}
	types := desc.GetStreamTypes()
	slices.Sort(types)
	if !slices.Equal(c.types, types) || !proto.Equal(c.PositionInfo(), desc.GetPositions()) {
		return connect.NewError(connect.CodeFailedPrecondition, "cell configuration changed")
	}
	return c.Check(ctx)
}

// Ack keeps the full-grant ID off the wire for a prefix. A rolling
// deployment can route this call to an older server after discovery.
func (c *httpCell) Ack(ctx context.Context, req *v.AckRequest) (*v.AckResponse, error) {
	if req.GetThroughPosition() != "" {
		req = v.AckRequest_builder{Subscriber: req.GetSubscriber(), PrefixGrantId: req.GetGrantId(), ThroughPosition: req.GetThroughPosition()}.Build()
	}
	return c.ClusterServiceClient.Ack(ctx, req)
}

func (c *httpCell) SubscriberProgress(ctx context.Context, names []string) ([]Progress, error) {
	resp, err := c.info.ReadSubscriberProgress(ctx, v.ReadSubscriberProgressRequest_builder{Subscribers: names}.Build())
	if err != nil {
		return nil, err
	}
	out := make([]Progress, len(resp.GetSubscribers()))
	for i, s := range resp.GetSubscribers() {
		p := s.GetProgress()
		item := Progress{Source: s.GetSource(), Name: p.GetName(), TotalEvents: p.GetTotalEvents(), Behind: p.GetBehind(), Lag: p.GetLag().AsDuration(), Skipped: int(p.GetSkipped()), Stopped: p.GetStopped(), Failing: p.GetFailing(), Paused: p.GetPaused()}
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
