package celltest

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/commandtoken"
	"github.com/mashiro/urdr/store"
)

const (
	waiting    = v.PassedResponse_STATUS_WAITING
	passed     = v.PassedResponse_STATUS_PASSED
	noWrites   = v.PassedResponse_STATUS_NO_WRITES
	outOfRange = v.PassedResponse_STATUS_OUT_OF_RANGE
)

func wantPassed(t *testing.T, c urdr.Cell, sub, token string, want v.PassedResponse_Status) {
	t.Helper()
	got, err := c.Passed(t.Context(), v.PassedRequest_builder{Subscriber: sub, Token: token}.Build())
	if err != nil || got.GetStatus() != want {
		t.Fatalf("%s: passed = %v, %v; want %v", sub, got.GetStatus(), err, want)
	}
}

// wantWritten checks that Passed names the events behind a token. Its caller
// does not read the token itself.
func wantWritten(t *testing.T, c urdr.Cell, token string, want []commandtoken.Range) {
	t.Helper()
	got, err := c.Passed(t.Context(), v.PassedRequest_builder{Subscriber: "sub", Token: token}.Build())
	if err != nil || len(got.GetWritten()) != len(want) {
		t.Fatalf("written = %v, %v; want %+v", got, err, want)
	}
	for i, w := range got.GetWritten() {
		r := want[i]
		if w.GetStreamType() != r.Stream.Type || w.GetStreamId() != r.Stream.ID || w.GetFirstVersion() != r.First || w.GetLastVersion() != r.Last {
			t.Fatalf("written = %v, want %+v", got, want)
		}
	}
}

func refuseToken(t *testing.T, c urdr.Cell, token string, want connect.Code) {
	t.Helper()
	got, err := c.Passed(t.Context(), v.PassedRequest_builder{Subscriber: "sub", Token: token}.Build())
	if connect.CodeOf(err) != want {
		t.Fatalf("passed(%q) = %v, %v; want %v", token, got, err, want)
	}
}

// writer commits commands that append any number of events to its streams.
type writer struct {
	urdr.Cell
	t     *testing.T
	heads map[string]uint64
	next  int
}

func newWriter(t *testing.T, c urdr.Cell) *writer {
	t.Helper()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return &writer{Cell: c, t: t, heads: map[string]uint64{}}
}

// writes is how many events a command appends to a stream.
type writes struct {
	id     string
	events int
}

func (w *writer) request(ws ...writes) *v.CommitAtomicRequest {
	w.next++
	var ds []*v.CommitDecisionRequest
	for _, one := range ws {
		var events []*v.DecidedEvent
		for range one.events {
			events = append(events, v.DecidedEvent_builder{EventCase: "added", Data: []byte{1}}.Build())
		}
		ds = append(ds, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: one.id, Command: "add", CommandId: strconv.Itoa(w.next), ExpectedVersion: w.heads[one.id], Events: events}.Build())
		w.heads[one.id] += uint64(one.events)
	}
	return v.CommitAtomicRequest_builder{Decisions: ds}.Build()
}

func (w *writer) commit(ws ...writes) string {
	w.t.Helper()
	out, err := w.CommitAtomic(w.t.Context(), w.request(ws...))
	if err != nil {
		w.t.Fatal(err)
	}
	return out.GetToken()
}

func (w *writer) start(name string, r v.StartSubscriberRequest_builder) {
	w.t.Helper()
	r.Subscriber = name
	if _, err := w.StartSubscriber(w.t.Context(), r.Build()); err != nil {
		w.t.Fatal(err)
	}
}

// ack acknowledges the next grant of the subscriber, or a part of it.
func (w *writer) ack(name string, records int) {
	w.t.Helper()
	g, err := pullGrant(w.t.Context(), w, name)
	if err != nil || len(g.GetRecords()) < records {
		w.t.Fatal(name, g, err)
	}
	if _, err := w.Ack(w.t.Context(), v.AckRequest_builder{Subscriber: name, GrantId: g.GetGrantId(), ThroughPosition: g.GetRecords()[records-1].GetPosition()}.Build()); err != nil {
		w.t.Fatal(err)
	}
}

// streams returns two streams of one shard and one of another.
func (w *writer) streams() (a, b, elsewhere string) {
	a = "stream"
	shard := func(id string) int {
		return store.Shard(store.StreamRef{Type: "cart", ID: id}, w.Shards())
	}
	for i := 0; b == "" || elsewhere == ""; i++ {
		if id := strconv.Itoa(i); shard(id) == shard(a) {
			b = id
		} else {
			elsewhere = id
		}
	}
	return a, b, elsewhere
}

// checkTokenRanges reads back what each shape of command wrote, from the first
// answer and from every way to get the recorded one.
func checkTokenRanges(t *testing.T, c urdr.Cell) {
	w := newWriter(t, c)
	a, b, elsewhere := w.streams()
	w.commit(writes{a, 1})
	type answer struct {
		request *v.CommitAtomicRequest
		token   string
	}
	var answers []answer
	for _, shape := range [][]writes{
		{{a, 1}}, {{a, 3}}, {{a, 0}},
		{{a, 2}, {b, 3}}, {{a, 2}, {elsewhere, 3}}, {{elsewhere, 1}, {a, 1}},
		{{a, 2}, {b, 0}}, {{a, 0}, {b, 2}}, {{a, 0}, {elsewhere, 2}}, {{a, 0}, {b, 0}},
	} {
		before := map[string]uint64{}
		for _, one := range shape {
			before[one.id] = w.heads[one.id]
		}
		r := w.request(shape...)
		out, err := w.CommitAtomic(t.Context(), r)
		if err != nil {
			t.Fatal(shape, err)
		}
		answers = append(answers, answer{r, out.GetToken()})
		parsed, err := commandtoken.Parse(out.GetToken())
		if err != nil || parsed.Source == "" || parsed.Epoch == "" {
			t.Fatal(shape, parsed, err)
		}
		var want []commandtoken.Range
		for _, one := range shape {
			if one.events == 0 {
				continue
			}
			h, err := w.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: one.id, AfterVersion: before[one.id]}.Build())
			if err != nil || len(h.GetRecords()) != one.events {
				t.Fatal(shape, h, err)
			}
			want = append(want, commandtoken.Range{
				Stream: store.StreamRef{Type: "cart", ID: one.id}, First: before[one.id] + 1, Last: w.heads[one.id],
				Position: h.GetRecords()[one.events-1].GetPosition(),
			})
		}
		if !slices.Equal(parsed.Ranges, want) {
			t.Fatalf("%v: token = %+v, want %+v", shape, parsed.Ranges, want)
		}
		wantWritten(t, c, out.GetToken(), want)
	}
	// Later events do not change what an earlier command wrote.
	for _, one := range answers {
		again, err := w.CommitAtomic(t.Context(), one.request)
		if err != nil || !again.GetReplayed() || again.GetToken() != one.token {
			t.Fatal("replay", again, err)
		}
		ds := one.request.GetDecisions()
		lookup := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: ds[0].GetStreamId(), Command: "add", CommandId: ds[0].GetCommandId()}.Build()
		if len(ds) == 2 {
			found, err := w.LookupAtomic(t.Context(), v.LookupAtomicRequest_builder{First: lookup, SecondStreamType: "cart", SecondStreamId: ds[1].GetStreamId()}.Build())
			if err != nil || found.GetOutcome().GetToken() != one.token {
				t.Fatal("lookup", found, err)
			}
			continue
		}
		single, err := w.CommitDecision(t.Context(), ds[0])
		if err != nil || !single.GetReplayed() || single.GetToken() != one.token {
			t.Fatal("replay on one stream", single, err)
		}
		found, err := w.LookupDecision(t.Context(), lookup)
		if err != nil || found.GetOutcome().GetToken() != one.token {
			t.Fatal("lookup on one stream", found, err)
		}
	}
}

// checkTokenForged passes tokens that the Cell did not issue. A caller can change
// a token, so an event that it names is unknown and not lost.
func checkTokenForged(t *testing.T, c, other urdr.Cell) {
	w := newWriter(t, c)
	a, b, _ := w.streams()
	token := w.commit(writes{a, 2}, writes{b, 1})
	wantPassed(t, c, "sub", token, waiting)
	parsed, err := commandtoken.Parse(token)
	if err != nil {
		t.Fatal(err)
	}
	forge := func(ranges ...commandtoken.Range) string {
		return commandtoken.NewIssuer(parsed.Source, parsed.Epoch).Issue(parsed.Epoch, ranges...)
	}
	changed := func(change func(*commandtoken.Range)) string {
		r := parsed.Ranges[0]
		change(&r)
		return forge(r)
	}
	for name, bad := range map[string]string{
		"empty":             "",
		"position":          parsed.Ranges[0].Position,
		"a later version":   changed(func(r *commandtoken.Range) { r.Last++ }),
		"an unknown stream": changed(func(r *commandtoken.Range) { r.Stream.ID = "unknown" }),
		"a zero byte":       changed(func(r *commandtoken.Range) { r.Stream.ID = "a\x00" }),
		"no text":           changed(func(r *commandtoken.Range) { r.Stream.Type = "\xff" }),
		"a long name":       changed(func(r *commandtoken.Range) { r.Stream.ID = strings.Repeat("a", 1<<14) }),
		"another position":  changed(func(r *commandtoken.Range) { r.Position = parsed.Ranges[1].Position }),
		"three streams":     forge(append(parsed.Ranges, parsed.Ranges[0])...),
		"another Cell":      newWriter(t, other).commit(writes{a, 2}, writes{b, 1}),
	} {
		t.Run(name, func(t *testing.T) { refuseToken(t, c, bad, connect.CodeInvalidArgument) })
	}
	// A changed token answers for the events that it names.
	wantPassed(t, c, "sub", forge(parsed.Ranges[0]), waiting)
	wantPassed(t, c, "sub", changed(func(r *commandtoken.Range) { r.First++ }), waiting)
	wantPassed(t, c, "sub", forge(), noWrites)
	// A token does not take the place of a position either.
	single := w.commit(writes{a, 1})
	if _, err := c.PassedEvent(t.Context(), v.PassedEventRequest_builder{Subscriber: "sub", Position: single}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("took a token for a position:", err)
	}
	if _, err := c.Passed(t.Context(), v.PassedRequest_builder{Token: token}.Build()); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("no subscriber:", err)
	}
}

// checkTokenStart covers the commands before, across and after the place where
// a subscriber starts.
func checkTokenStart(t *testing.T, c urdr.Cell) {
	w := newWriter(t, c)
	a, b, elsewhere := w.streams()
	first := w.commit(writes{a, 1})
	split := w.commit(writes{a, 2})
	pair := w.commit(writes{a, 1}, writes{b, 1})
	last := w.commit(writes{b, 1})
	none := w.commit(writes{a, 0})
	all := []string{first, split, pair, last}
	want := func(name string, statuses ...v.PassedResponse_Status) {
		t.Helper()
		for i, status := range statuses {
			wantPassed(t, c, name, all[i], status)
		}
	}
	want("never", waiting, waiting, waiting, waiting)
	wantPassed(t, c, "never", none, noWrites)

	// The subscriber acknowledges a part of a command at a time.
	w.start("begin", v.StartSubscriberRequest_builder{})
	w.ack("begin", 2)
	want("begin", passed, waiting, waiting, waiting)
	w.start("in-split", v.StartSubscriberRequest_builder{FromSubscriber: new("begin")})
	w.ack("begin", 2)
	want("begin", passed, passed, waiting, waiting)
	w.start("in-pair", v.StartSubscriberRequest_builder{FromSubscriber: new("begin")})
	w.ack("begin", 2)
	want("begin", passed, passed, passed, passed)

	want("in-split", outOfRange, outOfRange, waiting, waiting)
	w.ack("in-split", 4)
	want("in-split", outOfRange, outOfRange, passed, passed)
	want("in-pair", outOfRange, outOfRange, outOfRange, waiting)
	w.ack("in-pair", 2)
	want("in-pair", outOfRange, outOfRange, outOfRange, passed)

	w.start("tail", v.StartSubscriberRequest_builder{FromNow: new(true)})
	want("tail", outOfRange, outOfRange, outOfRange, outOfRange)
	wantPassed(t, c, "tail", none, noWrites)
	// Starting again does not move the start.
	after := w.commit(writes{a, 2}, writes{elsewhere, 1})
	w.start("tail", v.StartSubscriberRequest_builder{FromNow: new(true)})
	wantPassed(t, c, "tail", after, waiting)
	// The streams are on two shards, so the grants come one by one.
	w.ack("tail", 1)
	wantPassed(t, c, "tail", after, waiting)
	for {
		g, err := pullGrant(t.Context(), c, "tail")
		if err != nil {
			t.Fatal(err)
		}
		if g.GetGrantId() == "" {
			break
		}
		wantPassed(t, c, "tail", after, waiting)
		if _, err := c.Ack(t.Context(), v.AckRequest_builder{Subscriber: "tail", GrantId: g.GetGrantId()}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	wantPassed(t, c, "tail", after, passed)
	want("tail", outOfRange, outOfRange, outOfRange, outOfRange)
}

// checkTokenParked parks a stream in the middle of a command. The checkpoint
// is then after events that the subscriber has not handled.
func checkTokenParked(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "token-parked", 2)
	w := newWriter(t, c)
	a, b := p.streams[0], p.streams[1]
	before := w.commit(writes{a, 1})
	command := w.commit(writes{a, 2}, writes{b, 1})
	other := w.commit(writes{b, 1})
	after := w.commit(writes{a, 1})
	d := p.granted(16, "a1 a2 a3 b1 b2 a4")
	failed := v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[2].GetPosition(), Error: "broken"}.Build()
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{failed}})
	wantPassed(t, c, p.sub, before, passed)
	wantPassed(t, c, p.sub, command, waiting)
	wantPassed(t, c, p.sub, other, passed)
	wantPassed(t, c, p.sub, after, waiting)
	d = p.granted(16, "a3 a4")
	p.acked(d, v.AckRequest_builder{ThroughPosition: failed.GetPosition()})
	wantPassed(t, c, p.sub, command, passed)
	wantPassed(t, c, p.sub, after, waiting)
	p.acked(p.granted(16, "a4"), v.AckRequest_builder{})
	wantPassed(t, c, p.sub, after, passed)
}

// checkTokenInherited starts a subscriber from one with a parked stream. It
// gets the unread events of that stream from before its start.
func checkTokenInherited(t *testing.T, c urdr.Cell) {
	p := newParker(t, c, "token-source", 2)
	w := newWriter(t, c)
	a, b := p.streams[0], p.streams[1]
	split := w.commit(writes{a, 2})
	pair := w.commit(writes{a, 1}, writes{b, 1})
	inherited := w.commit(writes{a, 2})
	d := p.granted(16, "a1 a2 a3 b1 a4 a5")
	failed := v.ParkedEvent_builder{Position: d.GetGrant().GetRecords()[1].GetPosition(), Error: "broken"}.Build()
	p.acked(d, v.AckRequest_builder{Park: []*v.ParkedEvent{failed}, MaxRetries: new(uint32(0))})

	w.start("token-copy", v.StartSubscriberRequest_builder{FromSubscriber: new(p.sub)})
	after := w.commit(writes{a, 1})
	copied := &parker{Cell: c, t: t, sub: "token-copy", streams: p.streams}
	want := func(name string, one, two, three, four v.PassedResponse_Status) {
		t.Helper()
		for i, status := range []v.PassedResponse_Status{one, two, three, four} {
			wantPassed(t, c, name, []string{split, pair, inherited, after}[i], status)
		}
	}
	// The copy gets a from its version 2 and nothing of b.
	want(copied.sub, outOfRange, outOfRange, waiting, waiting)
	d = copied.granted(16, "a2 a3 a4 a5")
	copied.acked(d, v.AckRequest_builder{ThroughPosition: d.GetGrant().GetRecords()[2].GetPosition()})
	want(copied.sub, outOfRange, outOfRange, waiting, waiting)
	copied.acked(copied.granted(16, "a5 a6"), v.AckRequest_builder{})
	// The stream is no longer parked, and what the copy got stays known.
	want(copied.sub, outOfRange, outOfRange, passed, passed)
	want(p.sub, waiting, waiting, waiting, waiting)
}

// checkTokenDeleted deletes a stream of a command. Nothing can then tell
// whether its events were handled.
func checkTokenDeleted(t *testing.T, c urdr.Cell) {
	w := newWriter(t, c)
	a, b, elsewhere := w.streams()
	for _, second := range []string{b, elsewhere} {
		left, right := w.commit(writes{a, 1}), w.commit(writes{second, 1})
		pair := w.commit(writes{a, 1}, writes{second, 1})
		if _, err := c.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: second}.Build()); err != nil {
			t.Fatal(err)
		}
		refuseToken(t, c, right, connect.CodeFailedPrecondition)
		refuseToken(t, c, pair, connect.CodeFailedPrecondition)
		wantPassed(t, c, "sub", left, waiting)
	}
}

// checkErasedDecision distinguishes reconciliation from replay. Neither
// execution nor a lookup of different input may recover the rejected body.
func checkErasedDecision(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	w := newWriter(t, c)
	for _, id := range []string{"accepted", "rejected"} {
		w.commit(writes{id, 1})
		rejected := id == "rejected"
		d := w.request(writes{id, 0}).GetDecisions()[0]
		if rejected {
			d.SetRejection([]byte("private rejection"))
		}
		if _, err := c.CommitDecision(ctx, d); err != nil {
			t.Fatal(err)
		}
		if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: id}.Build()); err != nil {
			t.Fatal(err)
		}
		if out, err := c.CommitDecision(ctx, d); out != nil || !cellatomic.IsDeleted(err) || cellatomic.ErasedProof(err) != nil {
			t.Fatalf("replay: %v, %v", out, err)
		}
		r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: id, Command: d.GetCommand(), CommandId: d.GetCommandId(), Prepared: true}.Build()
		if out, err := c.LookupDecision(ctx, r); out != nil || !cellatomic.IsDeleted(err) || cellatomic.ErasedProof(err) != nil {
			t.Fatalf("ordinary lookup: %v, %v", out, err)
		}
		r.SetReconcileErased(true)
		out, err := c.LookupDecision(ctx, r)
		proof := cellatomic.ErasedProof(err)
		if out != nil || proof == nil || proof.GetEpoch() != c.Epoch() || proof.GetRejected() != rejected || !slices.Equal(proof.GetVersions(), []uint64{1}) {
			t.Fatalf("reconcile %s: %v, %v, %v", id, out, err, proof)
		}
		r.SetPayload([]byte("other"))
		if out, err := c.LookupDecision(ctx, r); out != nil || !cellatomic.IDReused(err) || cellatomic.ErasedProof(err) != nil {
			t.Fatalf("changed input: %v, %v", out, err)
		}
	}
}

// CheckErasedProof forgets the ordinary outcome after an erasure. Only
// reconciliation of the exact prepared command may learn the decision.
func CheckErasedProof(t *testing.T, c urdr.Cell, forget func(stream, id string)) {
	t.Helper()
	ctx := t.Context()
	w := newWriter(t, c)
	for _, shape := range []string{"one", "first", "second"} {
		for _, rejected := range []bool{false, true} {
			a := shape + strconv.FormatBool(rejected)
			b := a + "-other"
			n := 1
			if rejected {
				n = 0
			}
			w.commit(writes{a, 1})
			ws := []writes{{a, n}}
			if shape != "one" {
				w.commit(writes{b, 1})
				ws = append(ws, writes{b, n})
			}
			req := w.request(ws...)
			first := req.GetDecisions()[0]
			for _, d := range req.GetDecisions() {
				d.SetPrepared(true)
				d.SetEpoch(c.Epoch())
				if rejected {
					d.SetRejection([]byte("private"))
				}
			}
			out, err := c.CommitAtomic(ctx, req)
			if err != nil {
				t.Fatal(err)
			}
			target := a
			if shape == "second" {
				target = b
			}
			if _, err := c.DeleteStream(ctx, v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: target}.Build()); err != nil {
				t.Fatal(err)
			}
			forget(a, first.GetCommandId())
			r := v.LookupDecisionRequest_builder{StreamType: "cart", StreamId: a, Command: "add", CommandId: first.GetCommandId(), Prepared: true, Epoch: c.Epoch()}.Build()
			lookup := func() error {
				if shape == "one" {
					reply, err := c.LookupDecision(ctx, r)
					if reply.HasOutcome() {
						t.Fatal("replayed erased outcome")
					}
					return err
				}
				reply, err := c.LookupAtomic(ctx, v.LookupAtomicRequest_builder{First: r, SecondStreamType: "cart", SecondStreamId: b}.Build())
				if reply.HasOutcome() {
					t.Fatal("replayed erased pair")
				}
				return err
			}
			if proof := cellatomic.ErasedProof(lookup()); proof != nil {
				t.Fatal("ordinary lookup returned a proof")
			}
			r.SetReconcileErased(true)
			err = lookup()
			p := cellatomic.ErasedProof(err)
			if p == nil || p.GetEpoch() != c.Epoch() || p.GetRejected() != rejected || !slices.Equal(p.GetVersions(), out.GetVersions()) {
				t.Errorf("%s: proof %v after forgetting the outcome: %v", a, p, err)
			}
			if shape == "first" {
				other := v.LookupAtomicRequest_builder{First: r, SecondStreamType: "cart", SecondStreamId: b + "-other"}.Build()
				if _, err := c.LookupAtomic(ctx, other); !cellatomic.IsDeleted(err) || cellatomic.ErasedProof(err) != nil {
					t.Errorf("another second target: %v", err)
				}
			}
			r.SetPayload([]byte("different"))
			if err := lookup(); !cellatomic.IsDeleted(err) || cellatomic.ErasedProof(err) != nil {
				t.Errorf("another request must stop without proof: %v", err)
			}
		}
	}
}
