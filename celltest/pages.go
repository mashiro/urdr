package celltest

import (
	"strconv"
	"testing"

	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// CheckWidePages checks pagination when legal events exceed the RPC message limit.
func CheckWidePages(t *testing.T, c urdr.Cell) {
	ctx := t.Context()
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	const total = 96
	ev := v.DecidedEvent_builder{EventCase: "added", Data: make([]byte, 60000)}.Build()
	events := make([]*v.DecidedEvent, 16)
	for i := range events {
		events[i] = ev
	}
	for i := 0; i < total; i += len(events) {
		if _, err := c.CommitDecision(ctx, v.CommitDecisionRequest_builder{StreamType: "cart", StreamId: "wide", Command: "add", CommandId: strconv.Itoa(i), ExpectedVersion: uint64(i), Events: events}.Build()); err != nil {
			t.Fatal(err)
		}
	}
	check := func(t *testing.T, recs []*v.ClusterRecord, err error, seen int, reverse bool) int {
		t.Helper()
		if err != nil || len(recs) == 0 || len(recs) == total {
			t.Fatalf("page at %d: %d records, %v", seen, len(recs), err)
		}
		for _, r := range recs {
			want := seen + 1
			if reverse {
				want = total - seen
			}
			if int(r.GetVersion()) != want {
				t.Fatalf("version %d, want %d", r.GetVersion(), want)
			}
			seen++
		}
		return seen
	}
	t.Run("history", func(t *testing.T) {
		for seen := 0; seen < total; {
			page, err := c.ReadHistory(ctx, v.ReadHistoryRequest_builder{StreamType: "cart", StreamId: "wide", AfterVersion: uint64(seen)}.Build())
			seen = check(t, page.GetRecords(), err, seen, false)
		}
	})
	for _, reverse := range []bool{true, false} {
		t.Run("reverse="+strconv.FormatBool(reverse), func(t *testing.T) {
			for seen := 0; seen < total; {
				r := v.ReadStreamPageRequest_builder{StreamType: "cart", StreamId: "wide", Reverse: reverse}.Build()
				if reverse {
					r.SetBeforeVersion(total + 1 - uint64(seen))
				} else {
					r.SetAfterVersion(uint64(seen))
				}
				page, err := c.ReadStreamPage(ctx, r)
				seen = check(t, page.GetRecords(), err, seen, reverse)
				if page.GetMore() != (seen < total) {
					t.Fatal("incorrect continuation")
				}
			}
		})
	}
	t.Run("latest", func(t *testing.T) {
		page, err := c.ReadLatest(ctx, v.ReadLatestRequest_builder{Limit: total}.Build())
		check(t, page.GetRecords(), err, total-len(page.GetRecords()), false)
	})
	t.Run("replay", func(t *testing.T) {
		cuts, err := c.CaptureReplay(ctx, v.CaptureReplayRequest_builder{StreamType: "cart"}.Build())
		if err != nil {
			t.Fatal(err)
		}
		seen := 0
		for _, cut := range cuts.GetCuts() {
			if cut.GetEndPosition() == "" {
				continue
			}
			r := v.ReadReplayRequest_builder{Source: cut.GetSource(), Shard: cut.GetShard(), EndPosition: cut.GetEndPosition()}.Build()
			for {
				page, err := c.ReadReplay(ctx, r)
				seen = check(t, page.GetRecords(), err, seen, false)
				if page.GetDone() {
					break
				}
				r.SetAfterPosition(page.GetNextPosition())
			}
		}
		if seen != total {
			t.Fatal(seen)
		}
	})
	t.Run("delivery", func(t *testing.T) {
		if _, err := c.StartSubscriber(ctx, v.StartSubscriberRequest_builder{Subscriber: "wide"}.Build()); err != nil {
			t.Fatal(err)
		}
		for seen := 0; seen < total; {
			d, err := c.PullDelivery(ctx, v.PullDeliveryRequest_builder{Subscriber: "wide"}.Build())
			grant := d.GetGrant()
			seen = check(t, grant.GetRecords(), err, seen, false)
			if _, err := c.Ack(ctx, v.AckRequest_builder{Subscriber: "wide", GrantId: grant.GetGrantId()}.Build()); err != nil {
				t.Fatal(err)
			}
		}
	})
}
