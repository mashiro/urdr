package adminsvc_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/store"
)

// changingStore answers Status's reads as a database where a scheduled
// command runs, or is scheduled, while the followers' progress is read:
// Overdue answers overdue[i] on its i-th call, and the progress is caught
// up.
type changingStore struct {
	store.Store
	overdue []int
	calls   int
}

func (s *changingStore) Overdue(context.Context) (int, error) {
	n := s.overdue[min(s.calls, len(s.overdue)-1)]
	s.calls++
	return n, nil
}

func (s *changingStore) Failures(context.Context) ([]store.Failure, error) { return nil, nil }

func (s *changingStore) Progress(context.Context, string) (store.Progress, error) {
	return store.Progress{Position: 7}, nil
}

func (s *changingStore) Skipped(context.Context, string) ([]store.Skipped, error) { return nil, nil }

func (s *changingStore) Paused(context.Context) ([]string, error) { return nil, nil }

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
			s := &changingStore{overdue: overdue}
			st, err := adminsvc.ReadStatus(t.Context(), s, []string{"projection"}, []adminsvc.Follower{{Name: "reactor", Partitions: 1}})
			if err != nil {
				t.Fatal(err)
			}
			if st.Overdue != 1 {
				t.Errorf("overdue = %d, want 1", st.Overdue)
			}
			if s.calls != 2 {
				t.Errorf("Overdue was read %d times, want before and after the progress", s.calls)
			}
		})
	}
}
