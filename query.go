package urdr

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"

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

// Page is a page of a List or an Index.
type Page[T any] struct {
	Items []T
	// Next is the token of the next page, empty after the last page.
	Next string
}

// PageOption configures the pages of a list.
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

// pageAfter returns the row that a page comes after and how many rows it has.
func pageAfter(token string, size int32, opts []PageOption) (*place, int32, error) {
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
	after, err := decodePlace(token)
	if err != nil {
		return nil, 0, connect.NewError(connect.CodeInvalidArgument, "invalid page token").WithCause(err)
	}
	return &after, size, nil
}

// place is the last row of a page, in the token of the next one.
type place struct{ Sort, ID string }

func (p place) token() (string, error) {
	b, err := json.Marshal(p)
	return base64.RawURLEncoding.EncodeToString(b), err
}

func decodePlace(token string) (place, error) {
	var p place
	b, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return p, err
	}
	if err := json.Unmarshal(b, &p); err != nil {
		return p, err
	}
	if p.ID == "" {
		return p, errors.New("no stream")
	}
	return p, nil
}

// Awaiter waits for a group or relay to handle everything that a command wrote.
type Awaiter interface {
	Await(context.Context, string) error
}
