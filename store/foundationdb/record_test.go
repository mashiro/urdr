package foundationdb

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// sealed gives the body of a log row its hash, so that only the body is wrong.
func sealed(body ...[]byte) []byte {
	raw := bytes.Join(body, nil)
	hash := sha256.Sum256(raw)
	return append(hash[:], raw...)
}

func mustStamp(t *testing.T, g *gateway, j int, position string) tuple.Versionstamp {
	t.Helper()
	s, err := g.stamp(j, position)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func storedRecord() *v.ClusterRecord {
	return v.ClusterRecord_builder{
		StreamType: "cart", StreamId: "a", Version: 7, Command: "add", RecordedMicros: 1,
		Event: v.DecidedEvent_builder{EventCase: "added", Data: []byte("data")}.Build(),
	}.Build()
}

// TestClientsSeeNoStorageFields keeps what only an adapter stores out of the
// message that clients get.
func TestClientsSeeNoStorageFields(t *testing.T) {
	var got []string
	fields := new(v.ClusterRecord).ProtoReflect().Descriptor().Fields()
	for i := range fields.Len() {
		got = append(got, string(fields.Get(i).Name()))
	}
	want := []string{
		"stream_id", "version", "position", "event", "recorded_micros", "command", "stream_type",
		"run_id", "caused_by", "correlation_id", "actor", "trace_parent",
	}
	if !slices.Equal(got, want) {
		t.Errorf("ClusterRecord has the fields %q, want %q", got, want)
	}
}

func TestStoredEvent(t *testing.T) {
	want := storedRecord()
	raw, err := encodeEvent("epoch", want)
	if err != nil {
		t.Fatal(err)
	}
	got := new(v.ClusterRecord)
	if epoch, ok := decodeEvent(raw, got); !ok || epoch != "epoch" || !proto.Equal(got, want) {
		t.Fatalf("decoded %q, %v, %v", epoch, got, ok)
	}
	refused := func(what string, raw []byte) {
		t.Helper()
		if epoch, ok := decodeEvent(raw, new(v.ClusterRecord)); ok {
			t.Errorf("%s: decoded with epoch %q", what, epoch)
		}
	}
	for n := range raw {
		refused(fmt.Sprintf("%d bytes", n), raw[:n])
		changed := bytes.Clone(raw)
		changed[n] ^= 1
		refused(fmt.Sprintf("another byte %d", n), changed)
	}
	// The hash of these is right.
	plain, err := proto.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	placed := storedRecord()
	placed.SetPosition("elsewhere")
	withPosition, err := proto.Marshal(placed)
	if err != nil {
		t.Fatal(err)
	}
	refused("nothing", sealed())
	refused("no epoch", sealed([]byte{0}, plain))
	refused("no record", sealed([]byte("\x05epoch")))
	refused("a longer epoch than the row", sealed([]byte{255}, plain))
	refused("a record without the epoch in front", sealed(plain))
	refused("a record without an event", sealed([]byte("\x05epoch\x10\x07")))
	refused("a record with a position", sealed([]byte("\x05epoch"), withPosition))

	for _, epoch := range []string{"", strings.Repeat("x", 256)} {
		if _, err := encodeEvent(epoch, want); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Errorf("encoded an epoch of %d bytes: %v", len(epoch), err)
		}
	}
}

// Every way to read an event refuses a row with another epoch than its place
// in the log, and none shows what the row holds beside the event.
func TestReadersCheckTheStoredEpoch(t *testing.T) {
	s := newFDBStorage(t, 2)
	ctx := t.Context()
	first := s.gateway(t)
	startList(t, first)
	if _, err := first.CommitDecision(ctx, decision("a", "one", 0, 3)); err != nil {
		t.Fatal(err)
	}
	ref := streamRef(decision("a", "one", 0, 1))
	j := first.shard(ref)
	s.restart(t)
	g := s.gateway(t)
	resumeList(t, g)
	if err := g.Audit(ctx); err != nil {
		t.Fatal(err)
	}
	page, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: ref.Type, StreamId: ref.ID}.Build())
	if err != nil || len(page.GetRecords()) != 3 {
		t.Fatal(page, err)
	}
	last := page.GetRecords()[2]

	readers := []struct {
		name string
		read func() ([]*v.ClusterRecord, error)
	}{
		{"history", func() ([]*v.ClusterRecord, error) {
			out, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: ref.Type, StreamId: ref.ID}.Build())
			return out.GetRecords(), err
		}},
		{"stream page", func() ([]*v.ClusterRecord, error) {
			out, err := g.ReadStreamPage(ctx, v.ReadStreamPageRequest_builder{StreamType: ref.Type, StreamId: ref.ID, Limit: 3, Reverse: true}.Build())
			return out.GetRecords(), err
		}},
		{"event", func() ([]*v.ClusterRecord, error) {
			out, err := g.ReadEvent(ctx, v.ReadEventRequest_builder{Position: last.GetPosition()}.Build())
			return []*v.ClusterRecord{out.GetRecord()}, err
		}},
		{"latest", func() ([]*v.ClusterRecord, error) {
			out, err := g.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: 3}.Build())
			return out.GetRecords(), err
		}},
		{"replay", func() ([]*v.ClusterRecord, error) {
			out, err := g.ReadReplay(ctx, v.ReadReplayRequest_builder{Source: s.domain, Shard: int32(j), EndPosition: last.GetPosition()}.Build())
			return out.GetRecords(), err
		}},
		{"parked", func() ([]*v.ClusterRecord, error) {
			out, err := read(ctx, g, func(tx fdb.ReadTransaction) (*[]*v.ClusterRecord, error) {
				records, _, err := g.heldPage(tx, j, lane{Position: last.GetPosition()}, ref, 1, 3)
				return &records, err
			})
			if err != nil {
				return nil, err
			}
			return *out, nil
		}},
		// The last two change the domain when they succeed or fail.
		{"delivery", func() ([]*v.ClusterRecord, error) {
			out, err := pullGrant(ctx, g, "list")
			return out.GetRecords(), err
		}},
		{"audit", func() ([]*v.ClusterRecord, error) { return []*v.ClusterRecord{last}, g.Audit(ctx) }},
	}

	key := g.key(j, "log", mustStamp(t, g, j, last.GetPosition()))
	whole := valueOf(t, s, key)
	rec := new(v.ClusterRecord)
	if epoch, ok := decodeEvent(whole, rec); !ok || epoch != first.log.Epoch() {
		t.Fatalf("stored epoch %q, %v, want %q", epoch, ok, first.log.Epoch())
	}
	with := func(epoch string) []byte {
		raw, err := encodeEvent(epoch, rec)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	plain, err := proto.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		raw      []byte
		restored bool
	}{
		{name: "the current epoch", raw: with(g.log.Epoch())},
		{name: "no epoch", raw: sealed([]byte{0}, plain)},
		{name: "a cut epoch", raw: sealed(whole[sha256.Size : sha256.Size+4])},
		{name: "a record alone", raw: sealed(plain)},
		{name: "a changed epoch", raw: append(append(bytes.Clone(whole[:sha256.Size+1]), 'x'), whole[sha256.Size+2:]...)},
		// A process that a restore has replaced can find an epoch that it does
		// not know, so this alone does not tell a damaged log.
		{name: "an unknown epoch", raw: with("unknown"), restored: true},
	} {
		s.edit(t, func(tx fdb.Transaction) { tx.Set(key, tc.raw) })
		for _, r := range readers[:len(readers)-1] {
			out, err := r.read()
			if err == nil || cellatomic.IsRestored(err) != tc.restored || !tc.restored && connect.CodeOf(err) != connect.CodeDataLoss {
				t.Errorf("%s with %s: %v, %v", r.name, tc.name, out, err)
			}
		}
	}

	s.edit(t, func(tx fdb.Transaction) { tx.Set(key, whole) })
	for _, r := range readers {
		out, err := r.read()
		if err != nil || len(out) == 0 {
			t.Errorf("%s: %v, %v", r.name, out, err)
		}
		for _, rec := range out {
			if unknown := rec.ProtoReflect().GetUnknown(); len(unknown) > 0 {
				t.Errorf("%s shows %q", r.name, unknown)
			}
		}
	}
	s.edit(t, func(tx fdb.Transaction) { tx.Set(key, with(g.log.Epoch())) })
	if err := g.Audit(ctx); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Error("audit:", err)
	}
	if err := g.Check(ctx); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Error("the damaged domain is not halted:", err)
	}
}

// The limit of an event counts everything that its row holds.
func TestEventLimit(t *testing.T) {
	s := newFDBStorage(t, 1)
	ctx := t.Context()
	g := s.gateway(t)
	commit := func(id string, size int) error {
		_, err := g.CommitDecision(ctx, v.CommitDecisionRequest_builder{
			StreamType: "cart", StreamId: id, Command: "add", CommandId: "one",
			Events: []*v.DecidedEvent{v.DecidedEvent_builder{EventCase: "added", Data: make([]byte, size)}.Build()},
		}.Build())
		return err
	}
	stored := func(id string) int {
		page, err := g.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: id}.Build())
		if err != nil || len(page.GetRecords()) != 1 {
			t.Fatal(id, err)
		}
		return len(valueOf(t, s, g.key(0, "log", mustStamp(t, g, 0, page.GetRecords()[0].GetPosition()))))
	}
	const size = maxValue / 2
	if err := commit("a", size); err != nil {
		t.Fatal(err)
	}
	largest := size + maxValue - stored("a")
	if err := commit("b", largest); err != nil {
		t.Fatal(err)
	}
	if n := stored("b"); n != maxValue {
		t.Fatalf("the largest event takes %d bytes, want %d", n, maxValue)
	}
	if err := commit("c", largest+1); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatal("a larger event:", err)
	}
}
