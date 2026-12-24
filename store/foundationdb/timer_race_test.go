package foundationdb

import (
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
)

func reserveOn(t *testing.T, g *gateway, id string) error {
	_, err := g.ChangeTimer(t.Context(), v.ChangeTimerRequest_builder{SourceEpoch: g.log.Epoch(),
		Timer: v.TimerName_builder{Kind: v.TimerName_KIND_DIRECT, Command: "add", Id: "late"}.Build(),
		Reserve: v.TimerReservation_builder{Epoch: g.log.Epoch(), ReservationId: "one", Schedule: v.ScheduledRequest_builder{
			TargetRules: "1/cart", Targets: []*v.StreamName{v.StreamName_builder{Type: "cart", Id: id}.Build()}, Due: timestamppb.New(time.Now().Add(time.Hour)),
		}.Build()}.Build(),
	}.Build())
	return err
}

// A deletion or an erasure commits between the reads of a reservation and its
// commit, or the other way round. The one that commits last sees the other.
func TestAReservationMeetsADeletion(t *testing.T) {
	remove := func(t *testing.T, g *gateway) error {
		_, err := g.DeleteStream(t.Context(), v.DeleteStreamRequest_builder{StreamType: "cart", StreamId: "quiet"}.Build())
		return err
	}
	closing := func(t *testing.T, g *gateway) error {
		_, err := g.BeginErasure(t.Context(), v.BeginErasureRequest_builder{SourceEpoch: g.log.Epoch(), OperationId: "op", StreamType: "cart", StreamId: "quiet"}.Build())
		return err
	}
	reserve := func(t *testing.T, g *gateway) error { return reserveOn(t, g, "quiet") }
	for name, tc := range map[string]struct {
		work, meanwhile func(*testing.T, *gateway) error
		refused         func(error) bool
	}{
		"a deletion ends first":     {reserve, remove, cellatomic.IsDeleted},
		"an erasure begins first":   {reserve, closing, emission.IsClosed},
		"a reservation comes first": {remove, reserve, func(err error) bool { return connect.CodeOf(err) == connect.CodeFailedPrecondition }},
	} {
		t.Run(name, func(t *testing.T) {
			c := newRaceCell(t)
			g, other := c.other(), c.other()
			db := &rival{Transactor: g.db, action: func(attempt int) error {
				if attempt > 1 {
					return nil
				}
				return tc.meanwhile(t, other)
			}}
			g.db = db
			if err := tc.work(t, g); !tc.refused(err) {
				t.Errorf("%v after %d attempts", err, db.attempts)
			}
		})
	}
}
