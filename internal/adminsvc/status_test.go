package adminsvc_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/store"
	"github.com/mashiro/urdr/urdrtest"
)

func TestStatusCountsACommandThatRunsOrIsScheduledWhileTheProgressIsRead(t *testing.T) {
	t.Parallel()
	for name, overdue := range map[string][]int{
		// Its events are stored after the progress is read, and it leaves
		// the schedule before the count after.
		"runs": {1, 0},
		// A reaction the progress shows scheduled it after the count
		// before.
		"is scheduled": {0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := urdrtest.NewCluster()
			ctx := t.Context()
			timer := cellstate.NameMessage(store.TimerName{Kind: store.TimerDirect, Command: "test", ID: "id"})
			sc := v.TimerReservation_builder{Epoch: s.Epoch(), ReservationId: "id", Schedule: v.ScheduledRequest_builder{
				TargetRules: "rules", Targets: []*v.StreamName{v.StreamName_builder{Type: "test", Id: "id"}.Build()}, Due: timestamppb.New(time.Now().Add(-time.Second)),
			}.Build()}.Build()
			schedule := func() error {
				_, err := s.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: timer, Reserve: sc}.Build())
				return err
			}
			if overdue[0] > 0 {
				if err := schedule(); err != nil {
					t.Fatal(err)
				}
			}
			st, err := adminsvc.ReadCellStatus(ctx, s, new(adminsvc.LedgerProbe), func() ([]adminsvc.Progress, error) {
				if overdue[1] > 0 {
					return nil, schedule()
				}
				_, err := s.ChangeTimer(ctx, v.ChangeTimerRequest_builder{Timer: timer, Cancel: sc}.Build())
				return nil, err
			})
			if err != nil {
				t.Fatal(err)
			}
			if st.Overdue != 1 {
				t.Errorf("overdue = %d, want 1", st.Overdue)
			}

		})
	}
}
