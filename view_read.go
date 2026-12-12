package urdr

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// ListOption configures View.List and StreamView.List queries.
type ListOption func(*listConfig)

type listConfig struct {
	query     store.ViewQuery
	pageToken string
	pageSize  int32
	afterTok  string
}

// PageToken resumes listing from the previous page's Next token.
func PageToken(token string) ListOption {
	return func(c *listConfig) { c.pageToken = token }
}

// PageSize sets the maximum number of items to return (default 50, max 1000).
func PageSize(n int32) ListOption {
	return func(c *listConfig) { c.pageSize = n }
}

// Desc sorts the list in descending order.
func Desc() ListOption {
	return func(c *listConfig) { c.query.Desc = true }
}

// AfterToken makes a background View's List wait until the view has passed
// the command consistency token before reading.
func AfterToken(token string) ListOption {
	return func(c *listConfig) { c.afterTok = token }
}

func (idx Index[V, T]) order(desc bool) ListOption {
	return func(c *listConfig) {
		c.query.Index, c.query.IndexKind = idx.name, idx.kind
		c.query.Desc = desc
	}
}

func (idx Index[V, T]) lower(op store.ViewRangeOp, v T) ListOption {
	return func(c *listConfig) {
		c.query.Index, c.query.IndexKind = idx.name, idx.kind
		c.query.MinOp, c.query.MinVal = op, v
	}
}

func (idx Index[V, T]) upper(op store.ViewRangeOp, v T) ListOption {
	return func(c *listConfig) {
		c.query.Index, c.query.IndexKind = idx.name, idx.kind
		c.query.MaxOp, c.query.MaxVal = op, v
	}
}

// Asc sorts the list by this secondary index in ascending order.
func (idx Index[V, T]) Asc() ListOption { return idx.order(false) }

// Desc sorts the list by this secondary index in descending order.
func (idx Index[V, T]) Desc() ListOption { return idx.order(true) }

// Eq filters rows where this index equals v.
func (idx Index[V, T]) Eq(v T) ListOption { return idx.lower(store.OpEq, v) }

// Gt filters rows where this index is strictly greater than v.
func (idx Index[V, T]) Gt(v T) ListOption { return idx.lower(store.OpGt, v) }

// Gte filters rows where this index is greater than or equal to v.
func (idx Index[V, T]) Gte(v T) ListOption { return idx.lower(store.OpGte, v) }

// Lt filters rows where this index is strictly less than v.
func (idx Index[V, T]) Lt(v T) ListOption { return idx.upper(store.OpLt, v) }

// Lte filters rows where this index is less than or equal to v.
func (idx Index[V, T]) Lte(v T) ListOption { return idx.upper(store.OpLte, v) }

// GetOption configures View.Get.
type GetOption func(*getConfig)

type getConfig struct {
	after string
}

// After makes a background View's Get wait until the view has passed the
// command consistency token before reading.
func After(token string) GetOption {
	return func(c *getConfig) { c.after = token }
}

func decodeViewRow[V proto.Message](name, key string, data []byte) (V, error) {
	msg := newProto[V]()
	if err := proto.Unmarshal(data, msg); err != nil {
		var zero V
		return zero, fmt.Errorf("urdr: decoding view %s key %q: %w", name, key, err)
	}
	return msg, nil
}

func (d *viewDefinition[V]) get(ctx context.Context, version int64, key string) (V, bool, error) {
	data, ok, err := d.app.engine.Store.GetView(ctx, d.name, version, key)
	if err != nil || !ok {
		var zero V
		return zero, false, err
	}
	msg, err := decodeViewRow[V](d.name, key, data)
	return msg, err == nil, err
}

func (d *viewDefinition[V]) getMany(ctx context.Context, version int64, keys []string) (map[string]V, error) {
	out := make(map[string]V)
	if len(keys) == 0 {
		return out, nil
	}
	unique := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if _, ok := seen[key]; !ok {
			unique = append(unique, key)
			seen[key] = struct{}{}
		}
	}
	rows, err := d.app.engine.Store.GetViews(ctx, d.name, version, unique)
	if err != nil {
		return nil, err
	}
	for key, data := range rows {
		msg, err := decodeViewRow[V](d.name, key, data)
		if err != nil {
			return nil, err
		}
		out[key] = msg
	}
	return out, nil
}

type viewCursor struct {
	Key string `json:"k"`
	Str string `json:"s,omitempty"`
	Int int64  `json:"i,omitempty"`
	Bol bool   `json:"b,omitempty"`
	Tim int64  `json:"t,omitempty"`
}

func encodeViewCursor(row store.ViewRow, idx string, kind store.IndexKind) string {
	c := viewCursor{Key: row.Key}
	if idx != "" {
		v := row.Indexes[idx]
		switch kind {
		case store.IndexString:
			c.Str, _ = v.(string)
		case store.IndexInt64:
			c.Int, _ = v.(int64)
		case store.IndexBool:
			c.Bol, _ = v.(bool)
		case store.IndexTime:
			if t, ok := v.(time.Time); ok {
				c.Tim = t.UnixNano()
			}
		}
	}
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeViewCursor(tok string, idx string, kind store.IndexKind) (key string, val any, err error) {
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return "", nil, err
	}
	var c viewCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return "", nil, err
	}
	if idx == "" {
		return c.Key, nil, nil
	}
	switch kind {
	case store.IndexString:
		return c.Key, c.Str, nil
	case store.IndexInt64:
		return c.Key, c.Int, nil
	case store.IndexBool:
		return c.Key, c.Bol, nil
	case store.IndexTime:
		return c.Key, time.Unix(0, c.Tim).UTC(), nil
	}
	return c.Key, nil, nil
}

func (d *viewDefinition[V]) list(ctx context.Context, version int64, await func(context.Context, string) error, opts ...ListOption) (Page[V], error) {
	var cfg listConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.pageSize < 0 {
		return Page[V]{}, connect.Errorf(connect.CodeInvalidArgument, "page size %d is negative", cfg.pageSize)
	}
	if cfg.pageSize == 0 {
		cfg.pageSize = 50
	}
	if cfg.pageSize > 1000 {
		cfg.pageSize = 1000
	}
	q := cfg.query
	if q.Index != "" && !d.indexNames[q.Index] {
		return Page[V]{}, connect.Errorf(connect.CodeInvalidArgument, "view %s has no index %q", d.name, q.Index)
	}
	if cfg.afterTok != "" && await != nil {
		if err := await(ctx, cfg.afterTok); err != nil {
			return Page[V]{}, queryFailure(err)
		}
	}
	q.View = d.name
	q.Version = version
	q.Limit = int(cfg.pageSize) + 1
	if cfg.pageToken != "" {
		k, v, err := decodeViewCursor(cfg.pageToken, q.Index, q.IndexKind)
		if err != nil {
			return Page[V]{}, connect.NewError(connect.CodeInvalidArgument, "invalid page token").WithCause(err)
		}
		q.HasAfter = true
		q.AfterKey = k
		q.AfterVal = v
	}
	rows, err := d.app.engine.Store.ListView(ctx, q)
	if err != nil {
		return Page[V]{}, queryFailure(err)
	}
	var next string
	if len(rows) > int(cfg.pageSize) {
		rows = rows[:cfg.pageSize]
		next = encodeViewCursor(rows[len(rows)-1], q.Index, q.IndexKind)
	}
	items := make([]V, len(rows))
	for i, row := range rows {
		msg, err := decodeViewRow[V](d.name, row.Key, row.Data)
		if err != nil {
			return Page[V]{}, engine.Failure(err)
		}
		items[i] = msg
	}
	return Page[V]{Items: items, Next: next}, nil
}
