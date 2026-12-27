package celltest

import (
	"fmt"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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
	first := &viewCell{emissionCell: &emissionCell{Cell: c, t: t}, contracts: map[string]string{}}
	first.read()
	first.extend(listed("1"))
	if c.Fill != nil {
		c.Fill()
	}

	type command struct {
		name string
		// build returns a command that reads z.
		build func(e *viewCell, a, z, email string) *v.CommitAtomicRequest
		// lists says that it reads the row of z and not z itself.
		lists bool
	}
	pair := func(e *viewCell, a, z string, numbers ...int32) *v.CommitAtomicRequest {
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
	single := func(e *viewCell, z string, rejection []byte) *v.CommitAtomicRequest {
		d := e.order(orders(), z, 1)
		e.follows(listed("1"), d)
		d.SetRejection(rejection)
		return v.CommitAtomicRequest_builder{Decisions: []*v.CommitDecisionRequest{d}}.Build()
	}
	commands := []command{
		{name: "a pair", build: func(e *viewCell, a, z, _ string) *v.CommitAtomicRequest { return pair(e, a, z, placed) }},
		{name: "a pair without events", build: func(e *viewCell, a, z, _ string) *v.CommitAtomicRequest { return pair(e, a, z) }},
		{name: "a decision without events", build: func(e *viewCell, _, z, _ string) *v.CommitAtomicRequest { return single(e, z, nil) }},
		{name: "a rejection", build: func(e *viewCell, _, z, _ string) *v.CommitAtomicRequest { return single(e, z, []byte("full")) }},
		{name: "a decision on a row", lists: true, build: func(e *viewCell, a, z, email string) *v.CommitAtomicRequest {
			return e.decided("row-"+a, a, 0, orderRow(0, "", ""), readOf("1", email, z+"=z"))
		}},
		{name: "a rejection for a row", lists: true, build: func(e *viewCell, a, z, email string) *v.CommitAtomicRequest {
			return e.decided("row-"+a, a, 0, nil, readOf("1", email, z+"=z"))
		}},
	}
	n := 0
	apart := func(n int) bool {
		shard := func(id string) int {
			return store.Shard(store.StreamRef{Type: "order", ID: fmt.Sprint(id, n)}, c.Shards())
		}
		return shard("b-") != shard("y-")
	}
	for _, command := range commands {
		want := cellatomic.IsDeleted
		if command.lists {
			want = reason(cellatomic.RowsChangedReason)
		}
		// On one shard the streams would share the end of the log, where a store
		// can find a conflict that they do not have elsewhere.
		for n++; c.Shards() > 1 && !apart(n); n++ {
		}
		a, z, email := fmt.Sprint("b-", n), fmt.Sprint("y-", n), fmt.Sprint(n, "@z")
		t.Run(command.name, func(t *testing.T) {
			e := &viewCell{emissionCell: &emissionCell{Cell: c, t: t, epoch: first.epoch, state: first.state, commands: 100 * n}, contracts: map[string]string{}}
			e.must(e.put(z, 0, orderRow(0, email, "z")))
			r := command.build(e, a, z, email)
			err := c.Interrupt(t, func(c urdr.Cell) error { return commitShaped(e, c, r) }, func() { e.remove(z) })
			e.want("the command", err, want)
			// Nothing of it stays, and it does not pass later either.
			e.want("the command again", commitShaped(e, c, r), want)
			h, err := e.ReadHistory(t.Context(), v.ReadHistoryRequest_builder{StreamType: "order", StreamId: a}.Build())
			if err != nil || len(r.GetDecisions()[0].GetEvents()) > 0 && h.GetThroughVersion() != 0 {
				t.Errorf("the refused command has written an event: %v, %v", h, err)
			}
		})
	}
}

// commitShaped sends a command on one stream as one that has no other part.
func commitShaped(e *viewCell, c urdr.Cell, r *v.CommitAtomicRequest) error {
	if len(r.GetDecisions()) > 1 || len(r.GetReads()) > 0 {
		_, err := c.CommitAtomic(e.t.Context(), r)
		return err
	}
	_, err := c.CommitDecision(e.t.Context(), r.GetDecisions()[0])
	return err
}
