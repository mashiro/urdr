// Package foundationdb opens FoundationDB URLs for run.
package foundationdb

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/run/internal/dburl"
	"github.com/mashiro/urdr/store/foundationdb"
)

// Driver binds a domain to the source and shard count in its URL.
type Driver struct{ Options []foundationdb.Option }

// Open opens a FoundationDB Cell with the default driver settings.
func Open(ctx context.Context, raw string, types []string) (urdr.Cell, error) {
	return Driver{}.Open(ctx, raw, types)
}

// Open validates the URL and checks ctx before the synchronous domain bind.
func (d Driver) Open(ctx context.Context, raw string, types []string) (urdr.Cell, error) {
	u, err := url.Parse(raw)
	if err != nil || !strings.HasPrefix(raw, "fdb://") || u.User != nil || u.Path != "" || u.Fragment != "" || strings.ContainsAny(u.Host, ":[]") || !cellatomic.ValidName(u.Host) {
		return nil, fmt.Errorf("%w: expected fdb://domain?source=identity&shards=count", dburl.ErrInvalid)
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed FoundationDB query", dburl.ErrInvalid)
	}
	for key, values := range q {
		if (key != "source" && key != "shards" && key != "cluster_file") || len(values) != 1 || values[0] == "" {
			return nil, fmt.Errorf("%w: unknown, empty or repeated FoundationDB setting %q", dburl.ErrInvalid, key)
		}
	}
	domain, source, file := u.Host, q.Get("source"), q.Get("cluster_file")
	shards, err := strconv.Atoi(q.Get("shards"))
	if err != nil || shards < 1 || shards > 256 || !cellatomic.ValidName(source) {
		return nil, fmt.Errorf("%w: FoundationDB requires source and shards (1 to 256)", dburl.ErrInvalid)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return foundationdb.OpenWithOptions(file, domain, source, shards, types, d.Options...)
}
