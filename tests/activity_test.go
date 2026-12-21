package urdr_test

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/durationpb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
)

func TestGetActivityCountsTheEventsStoredLately(t *testing.T) {
	t.Parallel()
	ctx := awaitCtx(t)
	f := newFixture(t)
	f.migrate(t)
	client := adminClient(t, f)

	empty, err := client.GetActivity(ctx, &urdrv1.GetActivityRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if empty.GetTotalEvents() != 0 || len(empty.GetCounts()) != 0 || empty.GetPartial() {
		t.Errorf("activity without events = %v, want nothing", empty)
	}

	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	deposits(t, f, 1, 2, 3)
	res, err := client.GetActivity(ctx, &urdrv1.GetActivityRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if res.GetTotalEvents() != 4 || res.GetPartial() {
		t.Errorf("total_events, partial = %d, %t; want 4, false", res.GetTotalEvents(), res.GetPartial())
	}
	if got := res.GetBucket().AsDuration(); got != time.Minute {
		t.Errorf("bucket = %s, want a minute: a sixtieth of the hour", got)
	}
	if res.GetBuckets() != 60 {
		t.Errorf("buckets = %d, want 60", res.GetBuckets())
	}
	if start := res.GetStart().AsTime(); time.Since(start) < 59*time.Minute || time.Since(start) > 61*time.Minute {
		t.Errorf("start = %s, want an hour ago", start)
	}
	counts := map[string]uint32{}
	for _, c := range res.GetCounts() {
		if c.GetStreamType() != "account" || c.GetBucket() < 58 || c.GetBucket() > 59 {
			t.Errorf("count = %v, want account's in the last buckets", c)
		}
		counts[c.GetEvent()] += c.GetCount()
	}
	if counts["opened"] != 1 || counts["deposited"] != 3 || len(counts) != 2 {
		t.Errorf("counts = %v, want 1 opened and 3 deposited", counts)
	}

	// A day in buckets of the least length allowed, a minute and a
	// thousandth of the window.
	day, err := client.GetActivity(ctx, urdrv1.GetActivityRequest_builder{
		Window: durationpb.New(24 * time.Hour), Bucket: durationpb.New(time.Second),
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if got := day.GetBucket().AsDuration(); got != 86400*time.Millisecond {
		t.Errorf("bucket = %s, want 1m26.4s", got)
	}
	if day.GetBuckets() != 1000 {
		t.Errorf("buckets = %d, want 1000", day.GetBuckets())
	}
	for _, c := range day.GetCounts() {
		if c.GetBucket() >= day.GetBuckets() {
			t.Errorf("count = %v, past the last of the buckets", c)
		}
	}

	// A bucket longer than the window is the window: one bucket.
	one, err := client.GetActivity(ctx, urdrv1.GetActivityRequest_builder{
		Window: durationpb.New(time.Hour), Bucket: durationpb.New(30 * 24 * time.Hour),
	}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if one.GetBucket().AsDuration() != time.Hour || one.GetBuckets() != 1 || time.Since(one.GetStart().AsTime()) > 61*time.Minute {
		t.Errorf("bucket, buckets, start = %s, %d, %s; want an hour, 1, an hour ago",
			one.GetBucket().AsDuration(), one.GetBuckets(), one.GetStart().AsTime())
	}

	_, err = client.GetActivity(ctx, urdrv1.GetActivityRequest_builder{Window: durationpb.New(8 * 24 * time.Hour)}.Build())
	wantCode(t, err, connect.CodeInvalidArgument)
	_, err = client.GetActivity(ctx, urdrv1.GetActivityRequest_builder{Window: durationpb.New(time.Microsecond / 2)}.Build())
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestActivityIsPartialPastTheLimit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := newFixture(t)
	f.migrate(t)
	if _, err := f.open.Execute(ctx, openReq("1", "a@example.com")); err != nil {
		t.Fatal(err)
	}
	deposits(t, f, 1, 2, 3)
	s := f.another()

	a, err := s.ReadActivity(ctx, urdrv1.ReadActivityRequest_builder{SinceMicros: time.Now().Add(-time.Hour).UnixMicro(), BucketNanos: int64(time.Minute), Limit: 2}.Build())
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, c := range a.GetCounts() {
		n += int(c.GetCount())
	}
	if !a.GetPartial() || n != 2 || a.GetTotalEvents() == 0 {
		t.Errorf("activity = %+v, want the latest 2 counted, partial", a)
	}
	// Since after every event: nothing counted, and not partial.
	a, err = s.ReadActivity(ctx, urdrv1.ReadActivityRequest_builder{SinceMicros: time.Now().Add(time.Minute).UnixMicro(), BucketNanos: int64(time.Minute), Limit: 2}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if a.GetPartial() || len(a.GetCounts()) != 0 {
		t.Errorf("activity since later = %+v, want nothing, not partial", a)
	}
}
