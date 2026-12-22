package cellstate

import (
	"context"
	"encoding/json"
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
)

// Storage exposes the state of one cell and its immutable log geometry.
type Storage interface {
	urdrv1connect.CellStateServiceClient
	Shards() int
	ShardOf(string) (int, error)
	ComparePositions(string, string) (int, bool)
}

// Any permits an unconditional write.
const Any int64 = -1

// Get reads one key and decodes it when present.
func Get(ctx context.Context, c Storage, j int, key string, dest any) (int64, error) {
	res, err := c.GetState(ctx, v.GetStateRequest_builder{Shard: int32(j), Keys: []string{key}}.Build())
	if err != nil {
		return 0, err
	}
	if len(res.GetEntries()) != 1 || res.GetEntries()[0].GetKey() != key {
		return 0, connect.NewError(connect.CodeDataLoss, "missing state result")
	}
	entry := res.GetEntries()[0]
	if entry.GetVersion() != 0 && dest != nil {
		if err := Decode(entry, dest); err != nil {
			return 0, err
		}
	}
	return int64(entry.GetVersion()), nil
}

// Decode reads a structured entry, reporting damage rather than absence.
func Decode(entry *v.StateEntry, dest any) error {
	if err := json.Unmarshal(entry.GetValue(), dest); err != nil {
		return connect.NewError(connect.CodeDataLoss, "invalid state entry").WithCause(err)
	}
	return nil
}

// Put encodes a known internal state value under a version condition.
func Put(key string, value any, version int64) *v.StateChange {
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return v.StateChange_builder{Key: key, Value: data, IfVersion: version}.Build()
}

// Delete removes one entry under a version condition.
func Delete(key string, version int64) *v.StateChange {
	return v.StateChange_builder{Key: key, IfVersion: version, Delete: true}.Build()
}

// Apply commits all changes to one shard together.
func Apply(ctx context.Context, c Storage, j int, changes ...*v.StateChange) error {
	if len(changes) == 0 {
		return nil
	}
	_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: changes}.Build())
	return err
}

// ApplyAt is Apply for a worker at one handler version of a subscriber.
func ApplyAt(ctx context.Context, c Storage, j int, name string, version uint64, changes ...*v.StateChange) error {
	_, err := c.ApplyState(ctx, v.ApplyStateRequest_builder{Shard: int32(j), Subscriber: name, HandlerVersion: &version, Changes: changes}.Build())
	return err
}

// Scan reads a bounded, exclusive page.
func Scan(ctx context.Context, c Storage, j int, prefix, after string, limit int) ([]*v.StateEntry, error) {
	return scan(ctx, c, j, prefix, after, limit, "")
}

func scan(ctx context.Context, c Storage, j int, prefix, after string, limit int, poller string) ([]*v.StateEntry, error) {
	res, err := c.ScanState(ctx, v.ScanStateRequest_builder{Shard: int32(j), Prefix: prefix, After: after, Limit: uint32(limit), Poller: poller}.Build())
	if err != nil {
		return nil, err
	}
	return res.GetEntries(), nil
}

// Walk visits the entries of one prefix in bounded pages.
func Walk(ctx context.Context, c Storage, j int, prefix string, visit func(*v.StateEntry) error) error {
	return walk(ctx, c, j, prefix, "", visit)
}

func walk(ctx context.Context, c Storage, j int, prefix, poller string, visit func(*v.StateEntry) error) error {
	after := ""
	for {
		entries, err := scan(ctx, c, j, prefix, after, 128, poller)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if !strings.HasPrefix(e.GetKey(), prefix) || e.GetKey() <= after {
				return connect.NewError(connect.CodeDataLoss, "invalid state page")
			}
			if err := visit(e); err != nil {
				return err
			}
			after = e.GetKey()
		}
		if len(entries) < 128 {
			return nil
		}
	}
}

// Component escapes the two special characters in a state key segment.
func Component(value string) string { return componentEscaper.Replace(value) }

var componentEscaper = strings.NewReplacer("%", "%25", "/", "%2F")
