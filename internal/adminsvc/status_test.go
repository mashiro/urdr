package adminsvc_test

import (
	"testing"
	"time"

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
			s := urdrtest.NewCluster("cart")
			ctx := t.Context()
			sc := store.Scheduled{Key: "app/id", Command: "test", Due: time.Now().Add(-time.Second)}
			if overdue[0] > 0 {
				if err := cellstate.Schedule(ctx, s, sc); err != nil {
					t.Fatal(err)
				}
			}
			st, err := adminsvc.ReadCellStatus(ctx, s, func() ([]adminsvc.Progress, error) {
				if overdue[1] > 0 {
					return nil, cellstate.Schedule(ctx, s, sc)
				}
				return nil, cellstate.Cancel(ctx, s, sc)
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
