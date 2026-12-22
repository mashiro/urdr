package foundationdb

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/dburl"
)

// Driver opens an fdb:// URL, as Open does, with the settings that are not in
// the URL. Its Open method is an urdr.OpenCell.
type Driver struct {
	// Options are the store's, e.g. WithOutcomeRetention.
	Options []Option
}

// Open opens the Cell an fdb:// URL names, as Driver.Open does with no other
// settings. It is an urdr.OpenCell. The URL is
// fdb://domain?source=identity&shards=count, with cluster_file for a cluster
// file other than the default. Query values are URL-encoded. OpenDomain takes
// the same as arguments.
func Open(ctx context.Context, raw string) (urdr.Cell, error) {
	return Driver{}.Open(ctx, raw)
}

// Open validates the URL and checks ctx before the synchronous domain bind.
func (d Driver) Open(ctx context.Context, raw string) (urdr.Cell, error) {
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
	return OpenDomain(file, domain, source, shards, d.Options...)
}
