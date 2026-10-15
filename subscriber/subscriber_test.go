package subscriber_test

import (
	"context"
	"testing"

	"google.golang.org/protobuf/types/known/anypb"

	urdrv1 "github.com/mashiro/urdr/gen/urdr/v1"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/subscriber"
)

func TestOfDecodesItsStreamTypeAndPassesOthersBy(t *testing.T) {
	var got []int64
	handle := subscriber.Of(func(_ context.Context, _ *urdrv1.Event, e *testv1.AccountEvent) error {
		got = append(got, e.GetDeposited().GetAmount())
		return nil
	})
	event := func(m *anypb.Any) *urdrv1.Event { return urdrv1.Event_builder{Event: m}.Build() }
	deposited, err := anypb.New(testv1.AccountEvent_builder{Deposited: testv1.Deposited_builder{Amount: 3}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	other, err := anypb.New(testv1.Deposited_builder{Amount: 4}.Build())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []*urdrv1.Event{event(deposited), event(other)} {
		if err := handle(t.Context(), e); err != nil {
			t.Fatal(err)
		}
	}
	if len(got) != 1 || got[0] != 3 {
		t.Errorf("handled %v, want the account event's 3 only", got)
	}
}
