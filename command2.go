package urdr

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/store"
)

// Both is the state of a command on two streams: each stream's state.
type Both[A, B any] struct {
	A A
	B B
}

// Decide2 is the handler of a command on two streams: it decides events for
// each from both states and the command, and does not call external
// services (it may run more than once).
type Decide2[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message] func(state Both[A, B], ctx context.Context, cmd C) ([]EA, []EB, error)

// NewCommand2 binds a command message type to two streams, the fields
// naming their ids, and its handler: the command decides on both streams'
// state and appends to both in one transaction, or to neither. Use it when
// one decision needs two streams to agree, e.g. moving stock between two
// warehouses; for anything that may lag, prefer a reactor sending a command
// to each. The streams may be of the same type, but not the same stream
// (InvalidArgument). Its Result names the first stream, with both in
// Versions, in this order. It panics when the message type is already bound.
func NewCommand2[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, M any, C interface {
	*M
	proto.Message
}](a *Stream[A, EA], aID func(C) string, b *Stream[B, EB], bID func(C) string, decide Decide2[A, EA, B, EB, C],
	opts ...CommandOption[C]) *Command[Both[A, B], M] {
	return newCommand(a.app, opts,
		func(m *M) []store.StreamRef { return []store.StreamRef{a.ref(aID(C(m))), b.ref(bID(C(m)))} },
		func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (Both[A, B], []uint64, error) {
			var both Both[A, B]
			var va, vb uint64
			var err error
			if both.A, va, err = a.foldAt(ctx, refs[0].ID, at(upTo, 0)); err != nil {
				return both, nil, err
			}
			if both.B, vb, err = b.foldAt(ctx, refs[1].ID, at(upTo, 1)); err != nil {
				return both, nil, err
			}
			return both, []uint64{va, vb}, nil
		},
		func(ctx context.Context, state Both[A, B], cmd *M) ([][]store.NewEvent, Both[A, B], error) {
			ea, eb, err := decide(state, ctx, C(cmd))
			if err != nil {
				return nil, state, err
			}
			outA, sa, err := apply(a, state.A, ea)
			if err != nil {
				return nil, state, err
			}
			outB, sb, err := apply(b, state.B, eb)
			if err != nil {
				return nil, state, err
			}
			return [][]store.NewEvent{outA, outB}, Both[A, B]{A: sa, B: sb}, nil
		},
		func(ctx context.Context, refs []store.StreamRef, before, after []uint64, state Both[A, B]) {
			a.snapshot(ctx, refs[0], before[0], after[0], state.A)
			b.snapshot(ctx, refs[1], before[1], after[1], state.B)
		})
}
