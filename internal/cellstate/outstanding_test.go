package cellstate

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/google/uuid"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

type pendingPages struct {
	Storage
	epoch string
	rows  [][]*v.StateEntry
}

func (p pendingPages) Shards() int   { return len(p.rows) }
func (p pendingPages) Epoch() string { return p.epoch }
func (p pendingPages) ScanState(_ context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	var entries []*v.StateEntry
	for _, e := range p.rows[r.GetShard()] {
		if e.GetKey() > r.GetAfter() {
			entries = append(entries, e)
		}
		if uint32(len(entries)) == r.GetLimit() {
			break
		}
	}
	return v.ScanStateResponse_builder{Entries: entries}.Build(), nil
}

func TestPendingSendCursor(t *testing.T) {
	ctx := t.Context()
	var entries []*v.StateEntry
	for _, id := range []string{"a", "b", "c"} {
		request := v.Resend_builder{CommandId: uuid.NewSHA1(uuid.Nil, []byte(id)).String()}.Build()
		send := v.EffectSend_builder{Position: id, Resend: request}.Build()
		_, entry := Outstanding("handler", v.EffectRecord_builder{Send: send, Attempt: 2}.Build())
		entries = append(entries, entry)
	}
	if entries[0].GetKey() > entries[1].GetKey() {
		entries[0], entries[1] = entries[1], entries[0]
	}
	p := pendingPages{epoch: "one", rows: [][]*v.StateEntry{entries[:2], nil, entries[2:]}}
	req := v.ListPendingSendsRequest_builder{Limit: 1}.Build()
	full, err := PendingSends(ctx, p, &v.ListPendingSendsRequest{})
	if err != nil || len(full.GetSends()) != 3 {
		t.Fatal(full, err)
	}
	for i, want := range full.GetSends() {
		page, err := PendingSends(ctx, p, req)
		if err != nil || len(page.GetSends()) != 1 || page.GetSends()[0].GetKey() != want.GetKey() || (page.GetNextCursor() == "") != (i == 2) {
			t.Fatalf("page %d: %v %v", i, page, err)
		}
		req.SetCursor(page.GetNextCursor())
		if i == 0 {
			p.rows[0] = p.rows[0][1:]
			p.epoch = "two"
			if _, err := PendingSends(ctx, p, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
				t.Fatal(err)
			}
			p.epoch = "one"
		}
	}
	for _, cursor := range []string{"one/0/bad", "one/0/" + uuid.Nil.String(), "one/0//" + uuid.Nil.String(), "one/3/a/" + uuid.Nil.String(), "one/-1/a/" + uuid.Nil.String()} {
		req.SetCursor(cursor)
		if _, err := PendingSends(ctx, p, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatal(err)
		}
	}
	req.SetCursor("")
	req.SetLimit(101)
	if _, err := PendingSends(ctx, p, req); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal(err)
	}
	req.SetLimit(1)
	p.rows[0][0].SetVersion(4)
	if _, err := PendingSends(ctx, p, req); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatal(err)
	}
}

// scannedRows are the rows of one shard. It counts those that it returned.
type scannedRows struct {
	Storage
	rows []*v.StateEntry
	read int
}

func (s *scannedRows) ScanState(_ context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	var entries []*v.StateEntry
	for _, e := range s.rows {
		if strings.HasPrefix(e.GetKey(), r.GetPrefix()) && e.GetKey() > r.GetAfter() && uint32(len(entries)) < r.GetLimit() {
			entries = append(entries, e)
		}
	}
	s.read += len(entries)
	return v.ScanStateResponse_builder{Entries: entries}.Build(), nil
}

// A shard can have many open sends while a destination is away. An event reads
// only its own.
func TestUndecidedSendsReadsOneEvent(t *testing.T) {
	c := new(scannedRows)
	want := map[string]bool{}
	const own = scanSize + 1
	for i := range 3 * scanSize {
		position, name := "epoch/0/12", "payments"
		switch {
		case i >= own+1:
			position = fmt.Sprintf("epoch/0/12%d", i)
		case i == own:
			name = "other"
		}
		send := v.EffectSend_builder{Position: position, Resend: v.Resend_builder{CommandId: uuid.NewSHA1(uuid.Nil, fmt.Append(nil, i)).String()}.Build()}.Build()
		_, entry := Outstanding(name, v.EffectRecord_builder{Send: send, Attempt: 1}.Build())
		c.rows = append(c.rows, entry)
		if i < own {
			want[EffectPrefix+send.GetResend().GetCommandId()] = true
		}
	}
	slices.SortFunc(c.rows, func(a, b *v.StateEntry) int { return strings.Compare(a.GetKey(), b.GetKey()) })
	keys, err := UndecidedSends(t.Context(), c, 0, "payments", "epoch/0/12")
	if err != nil || len(keys) != own || c.read != own+1 {
		t.Fatalf("%d sends, %v, after %d rows; want %d after %d", len(keys), err, c.read, own, own+1)
	}
	for _, key := range keys {
		if !want[key] {
			t.Errorf("%s is no send of the event", key)
		}
	}
}
