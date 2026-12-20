//go:build fdb

// Package foundationdb provides an embedded Store and a separate ClusterClient.
package foundationdb

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/fdbcell"
)

// Auditor verifies every shard prefix from offset 0 and checks subscriber lanes.
type Auditor interface {
	Audit(ctx context.Context) error
}

// Audit runs a full log audit from offset 0 on a FoundationDB cluster client.
func Audit(ctx context.Context, client urdr.ClusterClient) error {
	a, ok := client.(Auditor)
	if !ok {
		return errors.New("foundationdb: client does not support Audit")
	}
	return a.Audit(ctx)
}

// Option configures a FoundationDB cluster client.
type Option func(*config)

type config struct {
	opts []fdbcell.Option
}

// WithOutcomeRetention sets how long explicit command outcomes remain eligible
// for duplicate replay before expiry and background pruning (0 keeps explicit
// outcomes indefinitely). Positive values below 10s are raised to 10s to stay
// safely above clock skew.
func WithOutcomeRetention(d time.Duration) Option {
	return func(c *config) {
		c.opts = append(c.opts, fdbcell.WithOutcomeRetention(d))
	}
}

// WithMaxGrantAge bounds how long one delivery grant can be renewed before
// RenewGrant rejects it with Aborted (default 5m; 0 disables the cap).
func WithMaxGrantAge(d time.Duration) Option {
	return func(c *config) {
		c.opts = append(c.opts, fdbcell.WithMaxGrantAge(d))
	}
}

// Open binds domain to source, shards (1–256) and the set of stream types in the database identified by
// clusterFile. Pass the returned client to urdr.ConnectClient. Never run
// writable copies of a source in different databases.
func Open(clusterFile, domain, source string, shards int, streamTypes ...string) (urdr.ClusterClient, error) {
	return OpenWithOptions(clusterFile, domain, source, shards, streamTypes)
}

type cellClient interface {
	urdr.ClusterClient
	Audit(context.Context) error
	SubscriberProgress(context.Context, []string) ([]fdbcell.SubscriberProgress, error)
}

type clientAdapter struct {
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
			Behind:      p.Behind,
		}
		if p.Halted {
			out[i].Err = connect.NewError(connect.CodeDataLoss, "subscriber lane halted")
			out[i].Stopped = true
		}
	}
	return out, nil
}

// OpenWithOptions binds domain to source, shards (1–256), and streamTypes with
// optional client settings.
func OpenWithOptions(clusterFile, domain, source string, shards int, streamTypes []string, opts ...Option) (urdr.ClusterClient, error) {
	var cfg config
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	g, err := fdbcell.OpenWithOptions(clusterFile, domain, source, shards, streamTypes, cfg.opts...)
	if err != nil {
		return nil, err
	}
	return &clientAdapter{cellClient: g.Client()}, nil
}
