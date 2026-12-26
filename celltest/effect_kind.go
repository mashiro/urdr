package celltest

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// commandFor is a command that an Action sends for the effect of a send to another
// application.
func commandFor(s *v.EffectSend) (sentCommand, *v.EffectSource, string) {
	r := cellatomic.SentEffect(s)
	return sentCommand{"add", "one", []string{"kind-" + s.GetResend().GetCommandId()}, ""}, r.GetEffect(), r.GetCommandId()
}

// wantSent expects the Cell to refuse every command for an effect that began as
// a request to another application.
func wantSent(t *testing.T, cell urdr.Cell, s *v.EffectSend) {
	t.Helper()
	one, source, id := commandFor(s)
	c := sendingCell{cell, source}
	two := one
	two.streams = append([]string{one.streams[0]}, one.streams[0]+"-other")
	for _, command := range []sentCommand{one, two} {
		if out, err := command.commit(t, c, id); out != nil || !cellatomic.HasReason(err, cellatomic.EffectSentReason) {
			t.Errorf("the command %v for a sent effect = %v, %v", command, out, err)
		}
		if out, err := command.lookup(t, c, id, source); out != nil || !cellatomic.HasReason(err, cellatomic.EffectSentReason) {
			t.Errorf("the lookup of %v for a sent effect = %v, %v", command, out, err)
		}
	}
	for _, stream := range two.streams {
		if h, err := cell.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: stream}.Build()); err != nil || h.GetThroughVersion() != 0 {
			t.Errorf("%s = %v, %v, want no events", stream, h, err)
		}
	}
}

// openSending returns a Cell with the Action "orders", whose handler "send"
// gets paid orders.
func openSending(t *testing.T, c urdr.Cell) (*handoverCell, *v.GroupContract) {
	t.Helper()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	e := &handoverCell{emissionCell: &emissionCell{Cell: c, t: t}}
	e.read()
	e.extend(declare(orders()))
	g := action(1, on("send", "paid"))
	e.must(e.start("orders", g))
	return e, g
}

// event stores an event and returns its delivery with the first attempt to send
// for it.
func (e *handoverCell) event(g *v.GroupContract, id string) (*v.PullDeliveryResponse, *v.RecordEffectRequest) {
	e.t.Helper()
	e.place(id, 0, paid)
	for {
		d := e.next("orders", g)
		for _, rec := range d.GetGrant().GetRecords() {
			if rec.GetStreamId() == id {
				return d, effectRequest("orders", d.GetGrant().GetGrantId(), rec.GetPosition(), e.epoch)
			}
		}
		e.must(e.ack("orders", d)) // The events of the commands.
	}
}

// checkEffectKinds sends a command for an effect and a request to another
// application, in either order. The first one has the effect.
func checkEffectKinds(t *testing.T, cell urdr.Cell) {
	e, g := openSending(t, cell)
	for i, command := range []sentCommand{
		{"add", "one", []string{"a"}, ""}, {"add", "one", []string{"b"}, "no"}, {"add", "one", []string{"c", "d"}, ""}, {"add", "one", []string{"e", "f"}, "no"},
	} {
		d, r := e.event(g, fmt.Sprint("command-", i))
		_, source, id := commandFor(r.GetSend())
		first, err := command.commit(t, sendingCell{cell, source}, id)
		e.must(err)
		want := proto.CloneOf(first)
		want.SetReplayed(true)
		adopted := v.AdoptedOutcome_builder{Command: command.command}.Build()
		for i, name := range command.streams {
			version := uint64(1)
			if command.rejection != "" {
				version = 0
			}
			adopted.SetStreams(append(adopted.GetStreams(), v.AdoptedOutcome_Stream_builder{StreamType: "cart", StreamId: name, Version: version}.Build()))
			if len(first.GetVersions()) > i && first.GetVersions()[i] != version {
				t.Fatal(first)
			}
		}
		want.SetAdopted(adopted)
		for range 2 {
			if out, err := e.RecordEffect(t.Context(), r); err != nil || out.HasRecord() || out.GetStarted() || !proto.Equal(out.GetDecided(), want) {
				t.Errorf("a request after %v = %v, %v, want %v", command, out, err, want)
			}
		}
		e.must(e.ack("orders", d)) // Nothing is under way.
	}

	d, r := e.event(g, "request")
	if out, err := e.RecordEffect(t.Context(), r); err != nil || !out.GetStarted() || out.HasDecided() {
		t.Fatal(out, err)
	}
	wantSent(t, cell, r.GetSend())
	r.SetAfter(1)
	r.SetDecision(decided(r.GetSend()))
	if out, err := e.RecordEffect(t.Context(), r); err != nil || out.HasDecided() || !proto.Equal(out.GetRecord().GetDecision(), r.GetDecision()) {
		t.Fatal(out, err)
	}
	e.must(e.ack("orders", d))
	wantSent(t, cell, r.GetSend())
}

// checkEffectKindRaces has two processes begin the same effect at the same time,
// one with a command and one with a request to another application.
func checkEffectKindRaces(t *testing.T, cell urdr.Cell) {
	e, g := openSending(t, cell)
	commands := 0
	const rounds = 60
	for n := range rounds {
		d, r := e.event(g, fmt.Sprint("race-", n))
		command, source, id := commandFor(r.GetSend())
		if n%4 == 3 {
			command.streams = append(command.streams, command.streams[0]+"-other")
		}
		var decision *v.CommitAtomicResponse
		var sent *v.RecordEffectResponse
		var refused, failed error
		// Either one gets a small lead, so that each is first sometimes.
		lead := [2]time.Duration{}
		lead[n%2] = time.Duration(n) * 100 * time.Microsecond
		var wg sync.WaitGroup
		wg.Go(func() {
			time.Sleep(lead[0])
			decision, refused = command.commit(t, sendingCell{cell, source}, id)
		})
		wg.Go(func() {
			time.Sleep(lead[1])
			sent, failed = e.RecordEffect(t.Context(), r)
		})
		wg.Wait()
		switch {
		case failed != nil:
			t.Fatalf("the request: %v", failed)
		case sent.HasDecided():
			commands++
			if refused != nil || decision.GetReplayed() || sent.GetDecided().GetToken() != decision.GetToken() {
				t.Fatalf("the request got %v, and the command %v, %v", sent, decision, refused)
			}
		case !sent.GetStarted() || !cellatomic.HasReason(refused, cellatomic.EffectSentReason):
			t.Fatalf("the request got %v, and the command %v, %v", sent, decision, refused)
		default:
			r.SetAfter(1)
			r.SetDecision(decided(r.GetSend()))
			if _, err := e.RecordEffect(t.Context(), r); err != nil {
				t.Fatal(err)
			}
		}
		e.must(e.ack("orders", d))
	}
	t.Logf("the command was first in %d of %d races", commands, rounds)
}
