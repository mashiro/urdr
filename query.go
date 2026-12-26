package urdr

import (
	"bytes"
	"context"
	"encoding"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/internal/engine"
)

// Read answers a query from a stream's state: a method of the state type
// taking the request, such as Cart.Get, as Decide is for a command.
type Read[S any, Q, R proto.Message] func(state S, ctx context.Context, q Q) (R, error)

// QueryOption configures a query on a stream's state.
type QueryOption[R proto.Message] func(*queryOptions[R])

type queryOptions[R proto.Message] struct {
	version func(R, uint64)
}

// WithResponseVersion sets the stream's version in the response, with its
// setter, e.g. (*cartv1.GetCartResponse).SetVersion, so that a client
// knows which version it read.
func WithResponseVersion[R proto.Message](set func(R, uint64)) QueryOption[R] {
	return func(o *queryOptions[R]) { o.version = set }
}

// StateQuery makes a query RPC answering from the state of the stream the
// request names, read from its events (or its snapshot) as a command reads
// it, so the answer includes every command that returned: read builds the
// response from the state. A request naming no stream is InvalidArgument,
// and a stream with no events (or deleted) NotFound, without calling read.
func StateQuery[S State[S, E], E, Q, R proto.Message](stream *Stream[S, E], id func(Q) string, read Read[S, Q, R], opts ...QueryOption[R]) Handler[Q, R] {
	var o queryOptions[R]
	for _, opt := range opts {
		opt(&o)
	}
	return func(ctx context.Context, q Q) (R, error) {
		var zero R
		sid := id(q)
		if sid == "" {
			return zero, connect.Errorf(connect.CodeInvalidArgument, "no %s id", stream.typ)
		}
		state, version, err := stream.StateAt(ctx, sid, 0)
		if err != nil {
			return zero, err
		}
		if version == 0 {
			return zero, connect.Errorf(connect.CodeNotFound, "%s not found", stream.ref(sid))
		}
		r, err := read(state, ctx, q)
		if err != nil {
			return zero, queryFailure(err)
		}
		if !r.ProtoReflect().IsValid() {
			return zero, engine.Failure(fmt.Errorf("%s: the query answered no response", stream.ref(sid)))
		}
		if o.version != nil {
			o.version(r, version)
		}
		return r, nil
	}
}

// AwaitQuery makes a query RPC that waits for a View or Action:
// it waits until the awaiter has handled the command whose token after
// returns (empty waits for nothing), then answers with query.
func AwaitQuery[Q, R proto.Message](p Awaiter, after func(Q) string, query Handler[Q, R]) Handler[Q, R] {
	return func(ctx context.Context, q Q) (R, error) {
		if err := p.Await(ctx, after(q)); err != nil {
			var zero R
			return zero, queryFailure(err)
		}
		r, err := query(ctx, q)
		if err != nil {
			var zero R
			return zero, queryFailure(err)
		}
		return r, nil
	}
}

// queryFailure is a query's error: a Connect error as it is, any other
// Internal, as for a command.
func queryFailure(err error) error {
	if ce := (*connect.Error)(nil); errors.As(err, &ce) {
		return err
	}
	return engine.Failure(uncoded{err})
}

// uncoded is the cause of a failure for which the application chose no code.
type uncoded struct{ error }

func (u uncoded) Unwrap() error { return u.error }

// codeChosen tells whether the application gave err its code, rather than
// queryFailure.
func codeChosen(err error) bool {
	ce := (*connect.Error)(nil)
	if !errors.As(err, &ce) {
		return false
	}
	_, wrapped := errors.Unwrap(ce).(uncoded)
	return !wrapped
}

// Page is a page of a list (Paginate).
type Page[T any] struct {
	Items []T
	// Next is the token of the next page, empty after the last page.
	Next string
}

// PageOption configures Paginate.
type PageOption func(*pageOptions)

type pageOptions struct {
	size, max int32
}

// WithPageSize sets the size of a page when the request asks for none (50
// by default), and the most a request gets when it asks for more (1000 by
// default). A size below 1, or a most below the size or not below
// math.MaxInt32, panics.
func WithPageSize(size, most int32) PageOption {
	if size < 1 || most < size || most == math.MaxInt32 {
		panic(fmt.Sprintf("urdr: WithPageSize(%d, %d): a page holds at least one item, the default is at most the most, and the most is below %d", size, most, int32(math.MaxInt32)))
	}
	return func(o *pageOptions) { o.size, o.max = size, most }
}

// Paginate reads one page of a list ordered by a key that tells its items
// apart (keyset pagination), for a list RPC with a page token and a page
// size (as Google's AIP-158 names them page_token, page_size and
// next_page_token). fetch reads up to limit items, in the list's order,
// whose keys come after the key given (nil for the first page): e.g. with
// WHERE id > $1 ORDER BY id LIMIT $2. key gives an item's key, which the
// next page's token holds, encoded as JSON; for an order by several
// columns, it is a struct of them, with exported fields. A key type that
// JSON would not carry whole (an unexported or omitted field, two fields
// of one JSON name, a pointer, an interface, a map or a func, or a type
// encoding itself that does not decode itself) panics, and a key holding
// a string that is not valid UTF-8 is Internal. An empty token asks for the
// first page, and a size of 0 for the default (WithPageSize); a negative
// size, or a token that is not a key of type K, is InvalidArgument. Items added or
// removed between pages do not shift the pages after them.
func Paginate[T, K any](ctx context.Context, token string, size int32, fetch func(ctx context.Context, after *K, limit int) ([]T, error), key func(T) K, opts ...PageOption) (Page[T], error) {
	checkKey[K]()
	after, size, err := pageAfter[K](token, size, opts)
	if err != nil {
		return Page[T]{}, err
	}
	items, err := fetch(ctx, after, int(size)+1)
	if err != nil {
		return Page[T]{}, queryFailure(err)
	}
	page := Page[T]{Items: items}
	if len(items) > int(size) {
		page.Items = items[:size]
		if page.Next, err = encodeToken(key(page.Items[size-1])); err != nil {
			return Page[T]{}, engine.Failure(err)
		}
	}
	return page, nil
}

// pageAfter returns the key that a page comes after and how many items it has.
func pageAfter[K any](token string, size int32, opts []PageOption) (*K, int32, error) {
	o := pageOptions{size: 50, max: 1000}
	for _, opt := range opts {
		opt(&o)
	}
	switch {
	case size < 0:
		return nil, 0, connect.Errorf(connect.CodeInvalidArgument, "page size %d is negative", size)
	case size == 0:
		size = o.size
	case size > o.max:
		size = o.max
	}
	if token == "" {
		return nil, size, nil
	}
	k, err := decodeToken[K](token)
	if err != nil {
		return nil, 0, connect.NewError(connect.CodeInvalidArgument, "invalid page token").WithCause(err)
	}
	return &k, size, nil
}

func encodeToken[K any](k K) (string, error) {
	if !validUTF8(reflect.ValueOf(k)) {
		return "", errors.New("the key holds a string that is not valid UTF-8, which JSON would change")
	}
	b, err := json.Marshal(k)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func decodeToken[K any](token string) (K, error) {
	var k K
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return k, err
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&k); err != nil {
		return k, err
	}
	if d.More() {
		return k, errors.New("more than a key")
	}
	if bytes.Equal(bytes.TrimSpace(b), []byte("null")) {
		return k, errors.New("no key")
	}
	return k, nil
}

// keyTypes are the key types checkKey checked.
var keyTypes sync.Map

// checkKey panics unless JSON carries every value of K whole: its own
// JSON or text encoding, or a basic kind, or arrays, slices and structs of
// such, a struct's fields exported and not omitted.
func checkKey[K any]() {
	t := reflect.TypeFor[K]()
	if _, ok := keyTypes.Load(t); ok {
		return
	}
	if err := keyType(t); err != nil {
		panic(fmt.Sprintf("urdr: Paginate's key %s: %v", t, err))
	}
	keyTypes.Store(t, true)
}

// basicKinds are the kinds JSON carries whole.
var basicKinds = map[reflect.Kind]bool{
	reflect.Bool: true, reflect.String: true,
	reflect.Int: true, reflect.Int8: true, reflect.Int16: true, reflect.Int32: true, reflect.Int64: true,
	reflect.Uint: true, reflect.Uint8: true, reflect.Uint16: true, reflect.Uint32: true, reflect.Uint64: true,
	reflect.Float32: true, reflect.Float64: true,
}

var (
	jsonMarshaler   = reflect.TypeFor[json.Marshaler]()
	jsonUnmarshaler = reflect.TypeFor[json.Unmarshaler]()
	textMarshaler   = reflect.TypeFor[encoding.TextMarshaler]()
	textUnmarshaler = reflect.TypeFor[encoding.TextUnmarshaler]()
)

func keyType(t reflect.Type) error {
	pt := reflect.PointerTo(t)
	if t.Kind() == reflect.Struct && t.NumField() > 1 {
		for f := range t.Fields() {
			if f.Anonymous && (f.Type.Implements(jsonMarshaler) || f.Type.Implements(textMarshaler) ||
				reflect.PointerTo(f.Type).Implements(jsonMarshaler) || reflect.PointerTo(f.Type).Implements(textMarshaler)) {
				return fmt.Errorf("its embedded %s encodes the whole key as itself, leaving out its other fields", f.Name)
			}
		}
	}
	switch {
	case t.Implements(jsonMarshaler):
		if !pt.Implements(jsonUnmarshaler) {
			return errors.New("it encodes itself as JSON but does not decode itself")
		}
		return nil
	case t.Implements(textMarshaler):
		if !pt.Implements(textUnmarshaler) && !pt.Implements(jsonUnmarshaler) {
			return errors.New("it encodes itself as text but does not decode itself")
		}
		return nil
	}
	switch k := t.Kind(); {
	case basicKinds[k]:
		return nil
	case k == reflect.Array || k == reflect.Slice:
		return keyType(t.Elem())
	case k == reflect.Struct:
		return structKey(t, map[string]string{})
	}
	return fmt.Errorf("JSON does not carry a %s whole", t.Kind())
}

// structKey checks a struct's fields, and those of the structs it embeds,
// whose JSON names (in any case, as decoding matches them) seen holds.
func structKey(t reflect.Type, seen map[string]string) error {
	for f := range t.Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "-" {
			return fmt.Errorf("JSON leaves out its field %s", f.Name)
		}
		if f.Anonymous && name == "" && f.Type.Kind() == reflect.Struct &&
			!f.Type.Implements(jsonMarshaler) && !f.Type.Implements(textMarshaler) {
			if err := structKey(f.Type, seen); err != nil {
				return fmt.Errorf("%s: %w", f.Name, err)
			}
			continue
		}
		if !f.IsExported() {
			return fmt.Errorf("JSON leaves out its unexported field %s", f.Name)
		}
		if name == "" {
			name = f.Name
		}
		if other, ok := seen[strings.ToLower(name)]; ok {
			return fmt.Errorf("its fields %s and %s have the same JSON name", other, f.Name)
		}
		seen[strings.ToLower(name)] = f.Name
		if err := keyType(f.Type); err != nil {
			return fmt.Errorf("%s: %w", f.Name, err)
		}
	}
	return nil
}

// validUTF8 reports whether the strings in a key are valid UTF-8, which
// JSON would otherwise change.
func validUTF8(v reflect.Value) bool {
	switch k := v.Kind(); {
	case k == reflect.String:
		return utf8.ValidString(v.String())
	case k == reflect.Array || k == reflect.Slice:
		for i := range v.Len() {
			if !validUTF8(v.Index(i)) {
				return false
			}
		}
	case k == reflect.Struct && !v.Type().Implements(jsonMarshaler) && !v.Type().Implements(textMarshaler):
		for i := range v.NumField() {
			if !validUTF8(v.Field(i)) {
				return false
			}
		}
	}
	return true
}

// Awaiter waits for a group or relay to handle everything that a command wrote.
type Awaiter interface {
	Await(context.Context, string) error
}
