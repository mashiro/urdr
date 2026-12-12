package urdr_test

import (
	"strings"
	"testing"
)

func TestMigratePreservesRecordedCommandOutcomes(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	f.migrate(t)
	ctx := t.Context()
	accepted := withID(openReq("1", "a@example.com"), "accepted")
	first, err := f.open.Execute(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	rejected := withID(openReq("1", "a@example.com"), "rejected")
	if _, err := f.open.Execute(ctx, rejected); err == nil {
		t.Fatal("want rejection")
	}
	for range 2 {
		if err := f.app.Migrate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	again, err := f.open.Execute(ctx, accepted)
	if err != nil {
		t.Fatal(err)
	}
	if again.Version != first.Version || again.Token != first.Token || again.State != first.State {
		t.Errorf("repeat = %+v, want %+v", again, first)
	}
	_, err = f.open.Execute(ctx, rejected)
	if err == nil || !strings.Contains(err.Error(), "already open") {
		t.Fatalf("error = %v", err)
	}
}
