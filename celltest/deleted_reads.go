package celltest

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

// InterruptedCell is a Cell for RunDeletedReads.
type InterruptedCell struct {
	urdr.Cell
	// Fill, if set, stores more streams of the type "order" once it is declared.
	Fill func()
	// Interrupt calls commit, which sends one command to the Cell that it gets,
	// and runs meanwhile when the command has read everything that it depends on
	// and has stored nothing.
	Interrupt func(t *testing.T, commit func(urdr.Cell) error, meanwhile func()) error
}

// RunDeletedReads checks that no command is decided on a stream that has gone
// since the command read it, if it writes nothing to that stream. An event that
// it writes conflicts by itself.
//
// The streams of each case have names of their own, which begin with "b-" for
// the one that the command writes and with "y-" for the one that goes.
func RunDeletedReads(t *testing.T, open func(*testing.T) InterruptedCell) {
	c := open(t)
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	first := &erasureCell{&viewCell{emissionCell: &emissionCell{Cell: c, t: t}, contracts: map[string]string{}}}
	first.read()
	first.extend(listed("1"))
	if c.Fill != nil {
		c.Fill()
	}

	type command struct {
		name string
		// build returns a command that reads z.
		build func(e *erasureCell, a, z, email string) *v.CommitAtomicRequest
		// lists says that it reads the row of z and not z itself.
		lists bool
	}
	pair := func(e *erasureCell, a, z string, numbers ...int32) *v.CommitAtomicRequest {
		x, y := e.order(orders(), a, 0, numbers...), e.order(orders(), z, 1)
		y.SetCommandId(x.GetCommandId())
		e.follows(listed("1"), x, y)
		r := v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{x, y}}.Build()
		if len(numbers) > 0 {
			r.SetRows([]*v.RowChange{orderRow(0, "", "")})
		}
		return r
	}
	// A command cannot bring back the state of a stream that it only reads.
	kept := pair(first, "a", "z", placed)
	kept.GetDecisions()[1].SetSnapshot(v.StreamSnapshot_builder{StateVersion: "s", Version: 1, Data: []byte("state of z")}.Build())
	first.want("a snapshot of a stream without an event", commitShaped(first, c, kept), code(connect.CodeInvalidArgument))
	single := func(e *erasureCell, z string, rejection []byte) *v.CommitAtomicRequest {
		d := e.order(orders(), z, 1)
		e.follows(listed("1"), d)
		d.SetRejection(rejection)
		return v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d}}.Build()
	}
	commands := []command{
		{name: "a pair", build: func(e *erasureCell, a, z, _ string) *v.CommitAtomicRequest { return pair(e, a, z, placed) }},
		{name: "a pair without events", build: func(e *erasureCell, a, z, _ string) *v.CommitAtomicRequest { return pair(e, a, z) }},
		{name: "a decision without events", build: func(e *erasureCell, _, z, _ string) *v.CommitAtomicRequest { return single(e, z, nil) }},
		{name: "a rejection", build: func(e *erasureCell, _, z, _ string) *v.CommitAtomicRequest { return single(e, z, []byte("full")) }},
		{name: "a decision on a row", lists: true, build: func(e *erasureCell, a, z, email string) *v.CommitAtomicRequest {
			return e.decided("row-"+a, a, 0, orderRow(0, "", ""), readOf("1", email, z+"=z"))
		}},
		{name: "a rejection for a row", lists: true, build: func(e *erasureCell, a, z, email string) *v.CommitAtomicRequest {
			return e.decided("row-"+a, a, 0, nil, readOf("1", email, z+"=z"))
		}},
	}
	type end struct {
		name string
		// before runs before the command, and meanwhile while it is under way.
		before, meanwhile func(e *erasureCell, op, z string)
		want              func(error) bool
	}
	begin := func(e *erasureCell, op, z string) { e.mustBeginErasure(op, z) }
	decide := func(e *erasureCell, op, _ string) { e.must(e.decide(op)) }
	ends := []end{
		{name: "a deletion", meanwhile: func(e *erasureCell, _, z string) { e.must(e.deleteStream(z)) }, want: cellatomic.IsDeleted},
		{name: "an erasure that begins", meanwhile: begin, want: emission.IsClosed},
		{name: "an erasure", meanwhile: func(e *erasureCell, op, z string) { begin(e, op, z); decide(e, op, z) }, want: cellatomic.IsDeleted},
		{name: "a whole erasure", meanwhile: func(e *erasureCell, op, z string) {
			begin(e, op, z)
			decide(e, op, z)
			e.must(e.finish(op))
		}, want: cellatomic.IsDeleted},
		{name: "the decision to erase", before: begin, meanwhile: decide},
	}
	n := 0
	apart := func(n int) bool {
		shard := func(id string) int {
			return store.Shard(store.StreamRef{Type: "order", ID: fmt.Sprint(id, n)}, c.Shards())
		}
		return shard("b-") != shard("y-")
	}
	for _, command := range commands {
		for _, end := range ends {
			want := end.want
			if command.lists {
				want = reason(cellatomic.RowsChangedReason)
				if end.name == "an erasure that begins" {
					continue // The list still has the row.
				}
			} else if end.before != nil {
				continue // The command is refused before it begins.
			}
			// On one shard the streams would share the end of the log, where a store
			// can find a conflict that they do not have elsewhere.
			for n++; c.Shards() > 1 && !apart(n); n++ {
			}
			a, z, email, op := fmt.Sprint("b-", n), fmt.Sprint("y-", n), fmt.Sprint(n, "@z"), fmt.Sprint("forget-", n)
			t.Run(command.name+" meets "+end.name, func(t *testing.T) {
				e := &erasureCell{&viewCell{emissionCell: &emissionCell{Cell: c, t: t, epoch: first.epoch, state: first.state, commands: 100 * n}, contracts: map[string]string{}}}
				e.must(e.put(z, 0, orderRow(0, email, "z")))
				if end.before != nil {
					end.before(e, op, z)
				}
				r := command.build(e, a, z, email)
				err := c.Interrupt(t, func(c urdr.Cell) error { return commitShaped(e, c, r) }, func() { end.meanwhile(e, op, z) })
				e.want("the command", err, want)
				// Nothing of it stays, and it does not pass later either.
				e.want("the command again", commitShaped(e, c, r), want)
				if len(r.GetDecisions()[0].GetEvents()) > 0 && e.length(a) != 0 {
					t.Error("the refused command has written an event")
				}
			})
		}
	}
}

// commitShaped sends a command on one stream as one that has no other part.
func commitShaped(e *erasureCell, c urdr.Cell, r *v.CommitAtomicRequest) error {
	if len(r.GetDecisions()) > 1 || len(r.GetReads()) > 0 {
		_, err := c.CommitAtomic(e.t.Context(), r)
		return err
	}
	_, err := c.CommitDecision(e.t.Context(), r.GetDecisions()[0])
	return err
}
