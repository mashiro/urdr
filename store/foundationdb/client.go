//go:build fdb

package foundationdb

import (
	"context"
	"errors"
	"fmt"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/fdbcell"
	"github.com/mashiro/urdr/internal/logposition"
)

// Auditor verifies every shard prefix from offset 0 and checks subscriber lanes.
type Auditor interface {
	Audit(ctx context.Context) error
}

// Audit runs a full log audit from offset 0 on a FoundationDB cluster client.
func Audit(ctx context.Context, client urdr.Cell) error {
	a, ok := client.(Auditor)
	if !ok {
		return errors.New("foundationdb: client does not support Audit")
	}
	return a.Audit(ctx)
}

// cellOptions converts the client settings to the gateway's.
func (c config) cellOptions() []fdbcell.Option {
	opts := []fdbcell.Option{fdbcell.WithOutcomeRetention(c.outcomeRetention)}
	if c.maxGrantAge != nil {
		opts = append(opts, fdbcell.WithMaxGrantAge(*c.maxGrantAge))
	}
	return opts
}

// Open binds domain to source, shards (1–256) and the set of stream types in the database identified by
// clusterFile. Pass the returned client to urdr.New. Never run
// writable copies of a source in different databases.
func Open(clusterFile, domain, source string, shards int, streamTypes ...string) (urdr.Cell, error) {
	return OpenWithOptions(clusterFile, domain, source, shards, streamTypes)
}

type cellClient interface {
	Close() error
	urdrv1connect.ClusterServiceClient
	StreamTypes() []string
	Check(context.Context) error
	urdr.CellSubscribers
	urdr.CellInspect
	urdr.CellAtomic
	urdr.CellState
	Migrate(context.Context) error
	Audit(context.Context) error
	SubscriberProgress(context.Context, []string) ([]fdbcell.SubscriberProgress, error)
}

type clientAdapter struct {
	logposition.Log
	cellClient
}

func (c *clientAdapter) SubscriberProgress(ctx context.Context, subscribers []string) ([]urdr.Progress, error) {
	raw, err := c.cellClient.SubscriberProgress(ctx, subscribers)
	if err != nil {
		return nil, err
	}
	out := make([]urdr.Progress, len(raw))
	for i, p := range raw {
		out[i] = urdr.Progress{
			Source:      p.Source,
			Name:        p.Name,
			TotalEvents: p.TotalEvents,
			Behind:      p.Behind, Lag: p.Lag, Paused: p.Paused, Skipped: p.Skipped,
		}
		if p.Halted {
			out[i].Err = connect.NewError(connect.CodeDataLoss, "subscriber lane halted")
			out[i].Stopped = true
		}
	}
	return out, nil
}

// OpenWithOptions binds domain to source, shards (1–256), and streamTypes with
// optional client settings. Its errors begin with "foundationdb:" and name
// the domain; errors.Is and errors.As reach the underlying error.
func OpenWithOptions(clusterFile, domain, source string, shards int, streamTypes []string, opts ...Option) (urdr.Cell, error) {
	var cfg config
	for _, opt := range opts {
		opt(&cfg)
	}
	g, err := fdbcell.OpenWithOptions(clusterFile, domain, source, shards, streamTypes, cfg.cellOptions()...)
	if err != nil {
		return nil, fmt.Errorf("foundationdb: open domain %q: %w", domain, err)
	}
	return &clientAdapter{cellClient: g.Client(), Log: logposition.Versionstamp(source, shards)}, nil
}
