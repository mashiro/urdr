package postgres_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
)

// A reservation must not decide by the mark that the stream had before a
// deletion or an erasure ended.
func TestAReservationWaitsForADeletion(t *testing.T) {
	t.Parallel()
	b := newBusyShard(t)
	ctx := t.Context()
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "LOCK TABLE urdr_grants, urdr_cell_state, urdr_streams IN EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	reserved := make(chan error, 1)
	go func() {
		_, err := b.ChangeTimer(ctx, v.ChangeTimerRequest_builder{SourceEpoch: b.Epoch(),
			Timer: v.TimerName_builder{Kind: v.TimerName_KIND_DIRECT, Command: "add", Id: "late"}.Build(),
			Reserve: v.TimerReservation_builder{Epoch: b.Epoch(), ReservationId: "one", Schedule: v.ScheduledRequest_builder{
				TargetRules: "1/cart", Targets: []*v.StreamName{v.StreamName_builder{Type: "cart", Id: "quiet"}.Build()}, Due: timestamppb.New(time.Now().Add(time.Hour)),
			}.Build()}.Build(),
		}.Build())
		reserved <- err
	}()
	for !b.blocks(tx.Conn()) {
		select {
		case err := <-reserved:
			t.Fatal("the reservation did not wait:", err)
		case <-time.After(time.Millisecond):
		}
	}
	if _, err := tx.Exec(ctx, "INSERT INTO urdr_deleted VALUES (0,'cart','quiet',now())"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-reserved; !cellatomic.IsDeleted(err) {
		t.Error("the reservation:", err)
	}
}
