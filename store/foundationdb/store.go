//go:build fdb

// Package foundationdb implements store.Store on FoundationDB.
package foundationdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"sync/atomic"
	"unicode/utf8"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/mashiro/urdr/coord"
	"github.com/mashiro/urdr/store"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
)

type localStore struct {
	db             fdb.Database
	domain, source string
	shards         int
	config         []byte
	heads          atomic.Pointer[[]uint64]
	tracer         atomic.Pointer[trace.Tracer]
}

type transaction struct {
	db  fdb.Transaction
	s   *localStore
	err error
}

func (*transaction) StoreWriter() {}

// OpenStore reserves a domain for the embedded engine. It refuses
// legacy layouts and incomplete restores without changing their reservations.
func OpenStore(path, domain, source string, shards int) (store.Store, error) {
	if shards < 1 || shards > 256 || domain == "" || source == "" || len(domain) > 512 || len(source) > 512 || !utf8.ValidString(domain) || !utf8.ValidString(source) {
		return nil, errors.New("invalid store layout")
	}
	if err := fdb.APIVersion(740); err != nil {
		return nil, err
	}
	db, err := fdb.OpenDatabase(path)
	if err != nil {
		return nil, err
	}
	s := &localStore{db: db, domain: domain, source: source, shards: shards, config: tuple.Tuple{"store-v1", source, shards}.Pack()}
	s.Trace(otel.GetTracerProvider())
	err = s.run(context.Background(), func(t *transaction) error { return t.binding(true) })
	if err != nil {
		return nil, err
	}
	return s, nil
}

func (t *transaction) binding(create bool) error {
	s := t.s
	a, b := tuple.Tuple{"dense", "layout", s.domain}, tuple.Tuple{"dense", "source", s.source}
	cfg, owner := t.db.Get(a), t.db.Get(b)
	// Layout 17 stored records under a byte-string domain. Check even
	// when both reservations are missing or were restored incorrectly.
	occupied := func(prefix tuple.Tuple) bool {
		return len(t.db.GetRange(prefix, fdb.RangeOptions{Limit: 1}).GetSliceOrPanic()) != 0
	}
	if occupied(tuple.Tuple{[]byte(s.domain)}) {
		return errors.New("legacy FoundationDB domain")
	}
	if create && cfg.MustGet() == nil && owner.MustGet() == nil {
		if occupied(t.key()) || occupied(tuple.Tuple{"urdr-chunks", "urdr-store", s.domain}) {
			return errors.New("missing FoundationDB reservations")
		}
		t.db.Set(a, s.config)
		t.db.Set(b, []byte(s.domain))
		return nil
	}
	if !bytes.Equal(cfg.MustGet(), s.config) || string(owner.MustGet()) != s.domain {
		return errors.New("layout mismatch")
	}
	return nil
}

func (s *localStore) run(ctx context.Context, fn func(*transaction) error) error {
	_, err := s.db.Transact(func(db fdb.Transaction) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := db.Options().SetTimeout(5000); err != nil {
			return nil, err
		}
		if err := db.Options().SetRetryLimit(20); err != nil {
			return nil, err
		}
		if err := db.Options().SetAutomaticIdempotency(); err != nil {
			return nil, err
		}
		t := &transaction{db: db, s: s}
		err := fn(t)
		if t.err != nil {
			return nil, t.err
		}
		if err != nil {
			return nil, err
		}
		return nil, ctx.Err()
	})
	return err
}

func (t *transaction) key(parts ...any) tuple.Tuple {
	k := tuple.Tuple{"urdr-store", t.s.domain}
	for _, p := range parts {
		switch v := p.(type) {
		case int16:
			k = append(k, int(v))
		case store.StreamRef:
			k = append(k, v.Type, v.ID)
		case store.EventKey:
			k = append(k, int(v.Shard), v.Seq)
		default:
			k = append(k, v)
		}
	}
	return k
}

// Chunk keys live under a separate tuple prefix so that a range scan over
// logical records counts each value once. A large value and every chunk are
// written in the same transaction, including when a smaller value replaces it.
const chunkBytes = 80_000

func chunks(key fdb.Key) fdb.Key {
	return append(tuple.Tuple{"urdr-chunks"}.Pack(), key...)
}

func chunkRange(key fdb.Key) fdb.KeyRange {
	prefix := chunks(key)
	return fdb.KeyRange{Begin: fdb.Key(append(slices.Clone(prefix), 0)), End: fdb.Key(append(prefix, 255))}
}

func (t *transaction) clear(k tuple.Tuple) {
	t.db.Clear(k)
	t.db.ClearRange(chunkRange(k.Pack()))
}

func (t *transaction) clearRange(k tuple.Tuple) {
	t.db.ClearRange(k)
	t.db.ClearRange(chunkRange(k.Pack()))
}

func (t *transaction) decode(key fdb.Key, raw []byte, out any) {
	if t.err != nil {
		return
	}
	// JSON never starts with a zero byte.
	if len(raw) == 9 && raw[0] == 0 {
		want := binary.BigEndian.Uint64(raw[1:])
		raw = nil
		for i, row := range t.db.GetRange(chunkRange(key), fdb.RangeOptions{}).GetSliceOrPanic() {
			if !bytes.Equal(row.Key, append(chunks(key), tuple.Tuple{i}.Pack()...)) {
				t.err = errors.New("missing value chunk")
				return
			}
			raw = append(raw, row.Value...)
		}
		if uint64(len(raw)) != want {
			t.err = errors.New("truncated store value")
			return
		}
	}
	t.err = json.Unmarshal(raw, out)
}

func (t *transaction) get(k tuple.Tuple, out any) bool {
	raw := t.db.Get(k).MustGet()
	if raw == nil {
		return false
	}
	t.decode(k.Pack(), raw, out)
	return true
}
func (t *transaction) put(k tuple.Tuple, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		t.err = err
		return
	}
	key := fdb.Key(k.Pack())
	t.db.ClearRange(chunkRange(key))
	if len(raw) > chunkBytes {
		for i, start := 0, 0; start < len(raw); i, start = i+1, start+chunkBytes {
			t.db.Set(append(chunks(key), tuple.Tuple{i}.Pack()...), raw[start:min(start+chunkBytes, len(raw))])
		}
		raw = binary.BigEndian.AppendUint64([]byte{0}, uint64(len(raw)))
	}
	t.db.Set(key, raw)
}

func (t *transaction) number(k tuple.Tuple) uint64 {
	var n uint64
	t.get(k, &n)
	return n
}

func (t *transaction) rows(k tuple.Tuple) []fdb.KeyValue {
	return t.db.GetRange(k, fdb.RangeOptions{}).GetSliceOrPanic()
}

func list[T any](t *transaction, k tuple.Tuple) []T {
	rows := t.rows(k)
	out := make([]T, len(rows))
	for i, r := range rows {
		t.decode(r.Key, r.Value, &out[i])
	}
	return out
}

func (t *transaction) signal(n coord.Notice) {
	t.db.Add(t.key("notice", int(n)), []byte{1, 0, 0, 0, 0, 0, 0, 0})
}

func (s *localStore) Source(ctx context.Context) (string, error) { return s.source, ctx.Err() }
func (s *localStore) Shards() int                                { return s.shards }
func (s *localStore) Migrate(ctx context.Context, also func(context.Context, store.Writer) error) error {
	return s.run(ctx, func(t *transaction) error {
		if err := t.binding(false); err != nil {
			return err
		}
		if also != nil {
			return also(ctx, t)
		}
		return nil
	})
}

func (s *localStore) Ping(ctx context.Context) error { return s.Migrate(ctx, nil) }
func (s *localStore) Trace(tp trace.TracerProvider) {
	tracer := tp.Tracer("urdr/foundationdb")
	s.tracer.Store(&tracer)
}

var errTaken = errors.New("unique value already claimed")

func (s *localStore) IsUniqueViolation(err error) bool { return errors.Is(err, errTaken) }
func (s *localStore) IsTransient(err error) bool {
	var e fdb.Error
	return errors.As(err, &e) && slices.Contains([]int{1007, 1009, 1020, 1021, 1031}, e.Code)
}
