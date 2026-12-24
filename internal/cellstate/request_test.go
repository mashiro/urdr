package cellstate

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// history keeps the entries of operator requests by shard, and counts those read.
type history struct {
	Storage
	shards []map[string]*v.StateEntry
	read   int
}

func newHistory(shards int) *history {
	h := &history{shards: make([]map[string]*v.StateEntry, shards)}
	for j := range h.shards {
		h.shards[j] = map[string]*v.StateEntry{}
	}
	return h
}

func (h *history) Shards() int { return len(h.shards) }

func (h *history) ScanState(_ context.Context, r *v.ScanStateRequest) (*v.ScanStateResponse, error) {
	var keys []string
	for k := range h.shards[r.GetShard()] {
		if strings.HasPrefix(k, r.GetPrefix()) && k > r.GetAfter() {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	keys = keys[:min(len(keys), int(r.GetLimit()))]
	h.read += len(keys)
	return v.ScanStateResponse_builder{Entries: Entries(keys, h.shards[r.GetShard()])}.Build(), nil
}

// add records a request at a number of microseconds.
func (h *history) add(shard, at int, r Request) {
	r.RequestedAt = time.UnixMicro(1_700_000_000_000_000 + int64(at)).UTC()
	r.ID = requestID(r.RequestedAt, shard)
	for _, c := range r.records() {
		h.shards[shard][c.GetKey()] = v.StateEntry_builder{Key: c.GetKey(), Version: 1, Value: c.GetValue()}.Build()
	}
}

// listed reads all pages and names the requests by their actors.
func (h *history) listed(t *testing.T, f RequestFilter, between func()) string {
	t.Helper()
	var out []string
	for range 1000 {
		page, next, err := Requests(t.Context(), h, f)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) > int(f.Limit) || next != 0 && len(page) == 0 {
			t.Fatalf("a page of %d requests, and more after %d", len(page), next)
		}
		for _, r := range page {
			out = append(out, r.Actor)
		}
		if next == 0 {
			return strings.Join(out, " ")
		}
		f.Before = next
		if between != nil {
			between()
		}
	}
	t.Fatal("the history has no end")
	return ""
}

func TestRequestPagesHaveEachEntryOnce(t *testing.T) {
	h := newHistory(3)
	h.add(0, 1, Request{Actor: "a", Name: "mail"})
	// Two requests of one time differ in their shard only.
	h.add(1, 4, Request{Actor: "b", Name: "mail", Operation: "op"})
	h.add(2, 4, Request{Actor: "c", Name: "list", Operation: "op"})
	h.add(0, 9, Request{Actor: "d", Name: "mail/2"})
	for limit := range uint32(5) {
		f := RequestFilter{Limit: limit + 1}
		if got := h.listed(t, f, nil); got != "d c b a" {
			t.Errorf("pages of %d: %s", f.Limit, got)
		}
	}
	at := func(n int) time.Time { return time.UnixMicro(1_700_000_000_000_000 + int64(n)) }
	for _, tt := range []struct {
		want string
		f    RequestFilter
	}{
		{"b a", RequestFilter{Name: "mail"}},
		{"d", RequestFilter{Name: "mail/2"}},
		{"c b", RequestFilter{Operation: "op"}},
		{"b", RequestFilter{Operation: "op", Name: "mail"}},
		{"", RequestFilter{Operation: "other"}},
		{"d c b", RequestFilter{Since: at(4)}},
		{"c b a", RequestFilter{Until: at(9)}},
		{"c b", RequestFilter{Since: at(4), Until: at(5)}},
		{"a", RequestFilter{Name: "mail", Until: at(4)}},
	} {
		tt.f.Limit = 1
		if got := h.listed(t, tt.f, nil); got != tt.want {
			t.Errorf("%+v: %q, want %q", tt.f, got, tt.want)
		}
	}
	// Another operator goes on while the pages are read.
	n := 10
	if got := h.listed(t, RequestFilter{Limit: 1}, func() {
		h.add(n%3, n, Request{Actor: "new"})
		n++
	}); got != "d c b a" {
		t.Error("beside new requests:", got)
	}
	if _, _, err := Requests(t.Context(), h, RequestFilter{Limit: 1001}); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Error("a page without a bound:", err)
	}
}

// A page must not cost more when the history or that of another target grows.
func TestRequestPagesReadLittle(t *testing.T) {
	h := newHistory(4)
	for i := range 2000 {
		h.add(i%4, i, Request{Actor: fmt.Sprint(i), Name: "busy"})
	}
	h.add(1, 0, Request{Actor: "quiet", Name: "quiet"})
	for name, want := range map[string]int{"": 10, "busy": 10, "quiet": 1} {
		h.read = 0
		page, _, err := Requests(t.Context(), h, RequestFilter{Name: name, Limit: 10})
		if err != nil || len(page) != want {
			t.Fatal(len(page), err)
		}
		if h.read > 40 {
			t.Errorf("read %d entries for a page of %q", h.read, name)
		}
	}
}

func TestLongErasureTargetFitsTheRequestIndex(t *testing.T) {
	name := strings.Repeat("%25", 512) + "-" + strings.Repeat("/", 512)
	prefix := (RequestFilter{Name: name}).prefix()
	r := Request{ID: 42, Name: name, Kind: RequestStreamErasure}
	key := r.records()[1].GetKey()
	if !strings.HasPrefix(key, prefix) || len(key) > 2048 {
		t.Fatalf("target index key has %d bytes, matches query: %v", len(key), strings.HasPrefix(key, prefix))
	}
}
