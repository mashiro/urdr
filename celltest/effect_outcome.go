package celltest

import (
	"fmt"
	"slices"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// sentCommand is a command that an Action sends to one stream or two.
type sentCommand struct {
	command, payload string
	streams          []string
	rejection        string
}

// sendingCell is a Cell with the event that the commands are sent for.
type sendingCell struct {
	urdr.Cell
	source *v.EffectSource
}

func newSendingCell(t *testing.T, c urdr.Cell, stream string) sendingCell {
	t.Helper()
	d := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: stream,
		Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()
	if _, err := c.CommitDecision(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	h, err := c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: stream}.Build())
	if err != nil {
		t.Fatal(err)
	}
	return sendingCell{c, v.EffectSource_builder{Position: h.GetRecords()[0].GetPosition(), ProcessingId: "sender"}.Build()}
}

func (s sentCommand) commit(t *testing.T, c sendingCell, id string) (*v.CommitAtomicResponse, error) {
	t.Helper()
	var ds []*v.CommitDecisionRequest
	for _, stream := range s.streams {
		head, err := c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: stream}.Build())
		if err != nil {
			t.Fatal(err)
		}
		d := v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, ExpectedVersion: head.GetThroughVersion(),
			Command: s.command, CommandId: id, Payload: []byte(s.payload), Effect: c.source, Rejection: []byte(s.rejection)}.Build()
		if s.rejection == "" {
			d.SetEvents([]*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()})
		}
		ds = append(ds, d)
	}
	if len(ds) == 1 {
		out, err := c.CommitDecision(t.Context(), ds[0])
		return cellatomic.Single(out), err
	}
	return c.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: ds}.Build())
}

func (s sentCommand) lookup(t *testing.T, c urdr.Cell, id string, effect *v.EffectSource) (*v.CommitAtomicResponse, error) {
	t.Helper()
	r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: s.streams[0], Command: s.command, CommandId: id, Payload: []byte(s.payload), Effect: effect}.Build()
	if len(s.streams) == 1 {
		out, err := c.LookupDecision(t.Context(), r)
		return cellatomic.Single(out.GetOutcome()), err
	}
	out, err := c.LookupAtomic(t.Context(), v.LookupAtomicRequest_builder{First: r, SecondStreamType: "cart", SecondStreamId: s.streams[1]}.Build())
	return out.GetOutcome(), err
}

// checkEffectOutcomes repeats an effect with every kind of change that another
// release can make to the command. The first one that was decided stays.
func checkEffectOutcomes(t *testing.T, cell urdr.Cell) {
	c := newSendingCell(t, cell, "effect-source")
	n := 0
	for _, written := range []bool{false, true} {
		for _, first := range []sentCommand{
			{"add", "one", []string{"a"}, ""},
			{"add", "one", []string{"a"}, "no"},
			{"add", "one", []string{"a", "b"}, ""},
			{"add", "one", []string{"a", "b"}, "no"},
		} {
			for _, next := range []sentCommand{
				first,
				{"add", "two", first.streams, ""},
				{"put", "one", first.streams, "never"},
				{"add", "one", []string{"c"}, ""},
				{"add", "one", []string{"b", "a"}, ""},
				{"put", "two", []string{"c", "d"}, ""},
				{"put", "two", []string{"b"}, "never"},
			} {
				n++
				t.Run(fmt.Sprintf("%v %v %v", written, first, next), func(t *testing.T) {
					id := fmt.Sprint("reaction/", n)
					own := func(s sentCommand) sentCommand {
						s.streams = slices.Clone(s.streams)
						for i := range s.streams {
							s.streams[i] += fmt.Sprint("-effect-", n)
						}
						return s
					}
					first, next := own(first), own(next)
					if written {
						for _, name := range []string{"a", "b", "c", "d"} {
							s := own(sentCommand{"add", "", []string{name}, ""})
							if _, err := s.commit(t, c, id+"/before/"+name); err != nil {
								t.Fatal(err)
							}
						}
					}
					out, err := first.commit(t, c, id)
					if err != nil || out.GetReplayed() || out.HasAdopted() {
						t.Fatal(out, err)
					}
					want := proto.CloneOf(out)
					want.SetReplayed(true)
					if next.command != first.command || next.payload != first.payload || !slices.Equal(next.streams, first.streams) {
						adopted := v.AdoptedOutcome_builder{Command: first.command}.Build()
						for i, name := range first.streams {
							adopted.SetStreams(append(adopted.GetStreams(), v.AdoptedOutcome_Stream_builder{StreamType: "cart", StreamId: name, Version: out.GetVersions()[i]}.Build()))
						}
						want.SetAdopted(adopted)
					}
					same := func(what string, got *v.CommitAtomicResponse, err error) {
						t.Helper()
						expected := proto.CloneOf(want)
						if len(next.streams) == 1 {
							// The answer to a command on one stream has one version. The others are in adopted.
							expected.SetVersions(expected.GetVersions()[:1])
						}
						if err != nil || !proto.Equal(got, expected) {
							t.Errorf("%s = %v, %v, want %v", what, got, err, expected)
						}
					}
					got, err := next.commit(t, c, id)
					same("the repetition", got, err)
					got, err = next.lookup(t, c, id, c.source)
					same("the lookup", got, err)
					// An ID of a caller is another one.
					if got, err := first.lookup(t, c, id, nil); got != nil || err != nil {
						t.Errorf("the lookup without an effect = %v, %v", got, err)
					}
					gone := first.streams[len(first.streams)-1]
					if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: gone}.Build()); err != nil {
						if first.rejection != "" && !written {
							return // There is nothing to delete.
						}
						t.Fatal(err)
					}
					if got, err := next.commit(t, c, id); got != nil || !cellatomic.IsDeleted(err) {
						t.Errorf("the repetition after a deletion = %v, %v", got, err)
					}
					if got, err := next.lookup(t, c, id, c.source); got != nil || !cellatomic.IsDeleted(err) {
						t.Errorf("the lookup after a deletion = %v, %v", got, err)
					}
				})
			}
		}
	}
}

// checkEffectOutcomeRaces has releases send for one effect at the same time, to
// a stream each. One of them is decided.
func checkEffectOutcomeRaces(t *testing.T, cell urdr.Cell) {
	c := newSendingCell(t, cell, "effect-race-source")
	const releases = 8
	for n := range 20 {
		id := fmt.Sprint("reaction/race-", n)
		var wg sync.WaitGroup
		outs, errs := make([]*v.CommitAtomicResponse, releases), make([]error, releases)
		start := make(chan struct{})
		for i := range releases {
			wg.Go(func() {
				<-start
				s := sentCommand{"add", fmt.Sprint(i), []string{fmt.Sprintf("race-%d-%d", n, i)}, ""}
				if i%4 == 3 {
					s.streams = append(s.streams, s.streams[0]+"-other")
				}
				outs[i], errs[i] = s.commit(t, c, id)
			})
		}
		close(start)
		wg.Wait()
		fresh := 0
		for i, out := range outs {
			if errs[i] != nil {
				t.Errorf("release %d: %v", i, errs[i])
			} else if !out.GetReplayed() {
				fresh++
			}
		}
		if fresh != 1 {
			t.Errorf("%d commands were decided for one effect", fresh)
		}
	}
}

// checkEffectOfNoEvent sends for positions that the Cell never issued.
func checkEffectOfNoEvent(t *testing.T, c urdr.Cell) {
	good := newSendingCell(t, c, "effect-no-event").source.GetPosition()
	at, err := store.ParsePosition(good)
	if err != nil {
		t.Fatal(err)
	}
	other, short := at, at
	other.Source, short.Key = "another", at.Key[:1]
	for _, position := range []string{"", "nowhere", other.String(), short.String()} {
		s := sendingCell{c, v.EffectSource_builder{Position: position, ProcessingId: "sender"}.Build()}
		for _, streams := range [][]string{{"no-event"}, {"no-event", "no-event-other"}} {
			if out, err := (sentCommand{"add", "one", streams, ""}).commit(t, s, "reaction/no-event"); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Errorf("a send for the position %q = %v, %v, want InvalidArgument", position, out, err)
			}
		}
	}
}

// checkEffectWithoutMark sends an effect as an App from before effects does over
// HTTP. A current one would not find the outcome under the stream, and send the
// command again.
func checkEffectWithoutMark(t *testing.T, c urdr.Cell) {
	one := func(stream string) *v.CommitDecisionRequest {
		return v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: stream, Command: "add", CommandId: "reaction/unmarked", Payload: []byte("one"),
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build()}}.Build()
	}
	if out, err := c.CommitDecision(t.Context(), one("unmarked")); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a command = %v, %v, want FailedPrecondition", out, err)
	}
	if out, err := c.CommitAtomic(t.Context(), v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{one("unmarked"), one("unmarked-other")}}.Build()); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Errorf("a command on two streams = %v, %v, want FailedPrecondition", out, err)
	}
	for _, stream := range []string{"unmarked", "unmarked-other"} {
		if h, err := c.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: stream}.Build()); err != nil || h.GetThroughVersion() != 0 {
			t.Errorf("%s = %v, %v, want no events", stream, h, err)
		}
	}
}
