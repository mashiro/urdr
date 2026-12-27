package urdr

import (
	"context"

	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// Both holds the states and ids of a command deciding on two streams.
type Both[A, B any] struct {
	A   A
	B   B
	AID string
	BID string
}

// Decide2 decides events for two streams from both states and cmd.
type Decide2[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message] func(state Both[A, B], ctx context.Context, cmd C) ([]EA, []EB, error)

// Decide2With is Decide2 receiving external input I loaded by Load.
type Decide2With[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message, I any] func(state Both[A, B], ctx context.Context, cmd C, in I) ([]EA, []EB, error)

// NewCommand2 binds command C to two streams in one atomic decision.
func NewCommand2[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message](
	a *Stream[A, EA], aID func(C) string,
	b *Stream[B, EB], bID func(C) string,
	decide Decide2[A, EA, B, EB, C],
	opts ...CommandOption[C],
) *Command[Both[A, B], C] {
	return NewCommand2With(a, aID, b, bID, nil, func(state Both[A, B], ctx context.Context, cmd C, _ struct{}) ([]EA, []EB, error) {
		return decide(state, ctx, cmd)
	}, opts...)
}

// NewCommand2With is NewCommand2 with an external Load function.
func NewCommand2With[A State[A, EA], EA proto.Message, B State[B, EB], EB proto.Message, C proto.Message, I any](
	a *Stream[A, EA], aID func(C) string,
	b *Stream[B, EB], bID func(C) string,
	load Load[C, I],
	decide Decide2With[A, EA, B, EB, C, I],
	opts ...CommandOption[C],
) *Command[Both[A, B], C] {
	if b.app != a.app {
		panic("urdr: both streams must belong to the same App")
	}
	c := &Command[Both[A, B], C]{
		app:     a.app,
		kept:    []keptStream{a, b},
		load:    loader(load),
		streams: func(m C) []store.StreamRef { return []store.StreamRef{a.ref(aID(m)), b.ref(bID(m))} },
		fold: func(ctx context.Context, refs []store.StreamRef, upTo []uint64) (Both[A, B], []uint64, []caseSet, bool, error) {
			both := Both[A, B]{AID: refs[0].ID, BID: refs[1].ID}
			var va, vb uint64
			var seenA, seenB caseSet
			var ca, cb bool
			var err error
			if both.A, va, seenA, ca, err = a.foldAt(ctx, refs[0].ID, at(upTo, 0)); err != nil {
				return both, nil, nil, false, err
			}
			if both.B, vb, seenB, cb, err = b.foldAt(ctx, refs[1].ID, at(upTo, 1)); err != nil {
				return both, nil, nil, false, err
			}
			return both, []uint64{va, vb}, []caseSet{seenA, seenB}, ca || cb, nil
		},
		decide: func(ctx context.Context, state Both[A, B], cmd C, in any) ([][]store.NewEvent, Both[A, B], error) {
			// Without a load function there is no input: its zero value.
			input, _ := in.(I)
			ea, eb, err := decide(state, ctx, cmd, input)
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
			return [][]store.NewEvent{outA, outB}, Both[A, B]{A: sa, B: sb, AID: state.AID, BID: state.BID}, nil
		},
		buildUniques: func(streams []store.StreamRef, versions []uint64, events [][]store.NewEvent) ([]store.UniqueOp, error) {
			ua, err := a.uniqueOps(streams[0], versions[0], events[0])
			if err != nil {
				return nil, err
			}
			ub, err := b.uniqueOps(streams[1], versions[1], events[1])
			if err != nil {
				return nil, err
			}
			return append(ua, ub...), nil
		},
		formerRows: func(refs []store.StreamRef, before []uint64, state Both[A, B]) []*v.RowChange {
			rb := b.formerRows(refs[1], before[1], state.B)
			for _, r := range rb {
				if r != nil {
					r.SetStreamIndex(1)
				}
			}
			return append(a.formerRows(refs[0], before[0], state.A), rb...)
		},
		rowChanges: func(ctx context.Context, refs []store.StreamRef, before []uint64, seen []caseSet, events [][]store.NewEvent, former []*v.RowChange, state Both[A, B]) ([]*v.RowChange, error) {
			ra, err := a.rowChanges(ctx, refs[0], before[0], seen[0], events[0], former[:len(a.lists)], state.A)
			if err != nil {
				return nil, err
			}
			rb, err := b.rowChanges(ctx, refs[1], before[1], seen[1], events[1], former[len(a.lists):], state.B)
			for _, r := range rb {
				r.SetStreamIndex(1)
			}
			return append(ra, rb...), err
		},
		snapshot: func(refs []store.StreamRef, before []uint64, seen []caseSet, events [][]store.NewEvent, state Both[A, B]) []store.SnapshotWrite {
			return append(a.snapshot(refs[0], before[0], seen[0], events[0], state.A), b.snapshot(refs[1], before[1], seen[1], events[1], state.B)...)
		},
	}
	return c.bind(opts, a.typ, b.typ)
}
