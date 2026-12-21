// Package foundationdb opens FoundationDB URLs for run.
package foundationdb

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/run"
	"github.com/mashiro/urdr/store/foundationdb"
)

// Driver binds a domain to the source and shard count in its URL.
type Driver struct{ Options []foundationdb.Option }

// Schemes returns the FoundationDB URL scheme.
func (Driver) Schemes() []string { return []string{"fdb"} }

// ParseURL requires explicit source and shards, even on first open.
func (d Driver) ParseURL(u *url.URL) (run.OpenCell, error) {
	if u.User != nil || u.Path != "" || u.Fragment != "" || strings.ContainsAny(u.Host, ":[]") || !cellatomic.ValidName(u.Host) {
		return nil, errors.New("expected fdb://domain?source=identity&shards=count")
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, errors.New("invalid FoundationDB query")
	}
	for key, values := range q {
		if (key != "source" && key != "shards" && key != "cluster_file") || len(values) != 1 || values[0] == "" {
			return nil, fmt.Errorf("unknown, empty or repeated FoundationDB setting %q", key)
		}
	}
	domain, source, file := u.Host, q.Get("source"), q.Get("cluster_file")
	shards, err := strconv.Atoi(q.Get("shards"))
	if err != nil || shards < 1 || shards > 256 || !cellatomic.ValidName(source) {
		return nil, errors.New("FoundationDB requires source and shards (1 to 256)")
	}
	return func(ctx context.Context, types []string) (urdr.Cell, error) {
		return d.open(ctx, file, domain, source, shards, types)
	}, nil
}
