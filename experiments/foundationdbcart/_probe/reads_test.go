package main

import (
	"context"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

func TestPagePolicy(t *testing.T) {
	for _, tc := range []struct {
		op             string
		after, through uint64
		want           bool
	}{
		{"GetCart", 1, 0, true}, {"GetCart", 0, 0, false}, {"GetCart", 2, 4, false},
		{"GetCart", ^uint64(0) - 1, 0, false}, {"GetTotals", 1, 0, false},
		{"AddItem", 1, 0, false}, {"CreateCart", 1, 0, false}, {"", 1, 0, false},
	} {
		if eligible(tc.op, tc.after, tc.through) != tc.want {
			t.Fatal(tc)
		}
	}
}

func TestReadPages(t *testing.T) {
	original := overlap
	defer func() { overlap = original }()
	s := openService()
	ctx := context.WithValue(t.Context(), operationKey{}, "GetCart")
	id := "pages"
	appendAt := func(n int) {
		t.Helper()
		r := localRequest(id, n)
		r.SetExpectedVersion(uint64(n))
		if _, err := s.CommitDecision(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 258; i++ {
		appendAt(i)
	}
	read := func(after, through uint64, want connect.Code) *v.ReadHistoryResponse {
		t.Helper()
		req := v.ReadHistoryRequest_builder{StreamId: id, AfterVersion: after, ThroughVersion: through}.Build()
		overlap = false
		a, err := s.ReadHistory(ctx, req)
		overlap = true
		b, other := s.ReadHistory(ctx, req)
		if want != 0 {
			if connect.CodeOf(err) != want || connect.CodeOf(other) != want {
				t.Fatal(err, other)
			}
			return nil
		}
		if err != nil || other != nil || !proto.Equal(a, b) {
			t.Fatalf("after %d through %d: %v %v", after, through, err, other)
		}
		return b
	}
	first := read(1, 0, 0)
	if first.GetThroughVersion() != 258 || len(first.GetRecords()) != 256 ||
		first.GetRecords()[0].GetVersion() != 2 || first.GetRecords()[255].GetVersion() != 257 {
		t.Fatal("first page")
	}
	appendAt(258)
	next := read(257, first.GetThroughVersion(), 0)
	if len(next.GetRecords()) != 1 || next.GetRecords()[0].GetVersion() != 258 {
		t.Fatal("pin moved")
	}
	if len(read(257, 0, 0).GetRecords()) != 2 || len(read(259, 0, 0).GetRecords()) != 0 {
		t.Fatal("latest")
	}
	if len(read(2, 258, 0).GetRecords()) != 256 || len(read(2, 2, 0).GetRecords()) != 0 {
		t.Fatal("boundary")
	}
	read(260, 0, connect.CodeInvalidArgument)
	read(3, 2, connect.CodeInvalidArgument)
	read(1, 260, connect.CodeOutOfRange)

	// A second writer commits between observing the head and issuing the
	// range. The same read transaction must still see the original suffix.
	_, err := s.db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
		current := tx.Get(head(id))
		if version(current.MustGet()) != 259 {
			t.Fatal("initial head changed")
		}
		appendAt(259)
		p := observePage(ctx)
		page, err := historyPage(p, tx, id, 258, 0, current)
		if err != nil || p.pending == nil || page.GetThroughVersion() != 259 ||
			len(page.GetRecords()) != 1 || page.GetRecords()[0].GetVersion() != 259 {
			t.Fatal(page, err)
		}
		return nil, nil
	})
	if err != nil || len(read(258, 0, 0).GetRecords()) != 2 {
		t.Fatal("fresh read missed new head", err)
	}
}
