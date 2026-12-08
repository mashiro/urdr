package urdr

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr/store"
)

// Both is the state of a command on two streams: each stream's state and
// id, in the command's order. AID and BID are the ids the command names,
// or the ones WithNewID made for it, so that a handler creating a stream
// can refer to it in the other stream's events.
type Both[A, B any] struct {
	A   A
	B   B
	AID string
	BID string
}

// Decide2 is the handler of a command on two streams: it decides events for
// each from both states and the command, and does not call external
// services (it may run more than once).
type Decide2[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message] func(state Both[A, B], ctx context.Context, cmd C) ([]EA, []EB, error)

// Decide2With is Decide2 for a handler that also takes what its Load
// loaded.
type Decide2With[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message, I any] func(state Both[A, B], ctx context.Context, cmd C, in I) ([]EA, []EB, error)

// NewCommand2 binds a command message type to two streams, the fields
// naming their ids, and its handler: the command decides on both streams'
// state and appends to both in one transaction, or to neither. Use it when
// one decision needs two streams to agree, e.g. moving stock between two
// warehouses; for anything that may lag, prefer a reactor sending a command
// to each. The streams may be of the same type, but not the same stream
// (InvalidArgument). Its Result names the first stream, with both in
// Versions, in this order. It panics when the message type is already bound.
func NewCommand2[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message](a *Stream[A, EA], aID func(C) string, b *Stream[B, EB], bID func(C) string, decide Decide2[A, EA, B, EB, C],
	opts ...CommandOption[C]) *Command[Both[A, B], C] {
	return NewCommand2With(a, aID, b, bID, nil, func(state Both[A, B], ctx context.Context, cmd C, _ struct{}) ([]EA, []EB, error) {
		return decide(state, ctx, cmd)
	}, opts...)
}

// NewCommand2With is NewCommand2 for a handler that needs an input from
// outside its streams, as NewCommandWith is for NewCommand.
func NewCommand2With[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message, I any](a *Stream[A, EA], aID func(C) string, b *Stream[B, EB], bID func(C) string,
	load Load[C, I], decide Decide2With[A, EA, B, EB, C, I], opts ...CommandOption[C]) *Command[Both[A, B], C] {
	return newCommand(a.app, opts, []string{a.typ, b.typ}, []keptStream{a, b},
		func(m C) []store.StreamRef { return []store.StreamRef{a.ref(aID(m)), b.ref(bID(m))} },
		func(ctx context.Context, refs []store.StreamRef, upTo []uint64, fresh bool) (Both[A, B], [2]uint64, bool, error) {
			both := Both[A, B]{AID: refs[0].ID, BID: refs[1].ID}
			var va, vb uint64
			var ca, cb bool
			var err error
			if both.A, va, ca, err = a.foldAt(ctx, refs[0].ID, at(upTo, 0), fresh); err != nil {
				return both, [2]uint64{}, false, err
			}
			if both.B, vb, cb, err = b.foldAt(ctx, refs[1].ID, at(upTo, 1), fresh); err != nil {
				return both, [2]uint64{}, false, err
			}
			return both, [2]uint64{va, vb}, ca || cb, nil
		},
		loader(load),
		func(ctx context.Context, state Both[A, B], cmd C, in any) ([2][]store.NewEvent, Both[A, B], error) {
			// The zero value when there is no load.
			input, _ := in.(I)
			ea, eb, err := decide(state, ctx, cmd, input)
			if err != nil {
				return [2][]store.NewEvent{}, state, err
			}
			outA, sa, err := apply(a, state.A, ea)
			if err != nil {
				return [2][]store.NewEvent{}, state, err
			}
			outB, sb, err := apply(b, state.B, eb)
			if err != nil {
				return [2][]store.NewEvent{}, state, err
			}
			return [2][]store.NewEvent{outA, outB}, Both[A, B]{A: sa, B: sb, AID: state.AID, BID: state.BID}, nil
		},
		func(ctx context.Context, refs []store.StreamRef, before [2]uint64, after []uint64, state Both[A, B]) {
			a.snapshot(ctx, refs[0], before[0], after[0], state.A)
			b.snapshot(ctx, refs[1], before[1], after[1], state.B)
		})
}
