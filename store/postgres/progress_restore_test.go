package postgres_test

import (
	"slices"
	"testing"

	"github.com/mashiro/urdr/internal/cellatomic"
)

// A restore between two statements of a read either comes after its snapshot or
// refuses it. A process from before the restore reads nothing afterwards.
func TestSubscriberProgressRefusesAProcessFromBeforeARestore(t *testing.T) {
	t.Parallel()
	for name, parked := range map[string]bool{"parked": true, "not parked": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			refused := 0
			for gap := 1; ; gap++ {
				f := newProgressFixture(t)
				f.start("ledger")
				if parked {
					f.park("ledger")
				}
				want := f.read([]string{"ledger"})
				restored := false
				*f.gaps = statementGaps{at: gap, move: func() {
					r, report := newPGStorage(t, f.pool).isolate(t)
					if err := r.Resume(t.Context(), approval(report)); err != nil {
						t.Fatal(err)
					}
					restored = true
				}}
				ps, err := f.reader.SubscriberProgress(t.Context(), []string{"ledger"})
				f.gaps.move = nil
				if !restored {
					if (refused > 0) != parked {
						t.Fatalf("%d reads were refused", refused)
					}
					return
				}
				if cellatomic.IsRestored(err) {
					refused++
				} else if err != nil || !slices.Equal([]counts{{ps[0].TotalEvents, ps[0].Behind, ps[0].Parked, ps[0].Lag > 0}}, want) {
					t.Errorf("progress = %+v, %v with a restore after statement %d, want %+v or a refusal", ps, err, gap, want)
				}
				if _, err := f.reader.SubscriberProgress(t.Context(), []string{"ledger"}); !cellatomic.IsRestored(err) {
					t.Errorf("a stale process reads progress after the restore: %v", err)
				}
			}
		})
	}
}
