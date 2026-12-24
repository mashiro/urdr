package urdr_test

import (
	"context"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

// fakeReceipts returns what take does and notes whether it committed.
type fakeReceipts struct {
	take      func([]string) []string
	committed bool
}

func (r *fakeReceipts) Transact(_ context.Context, fn func(struct{}) error) error {
	err := fn(struct{}{})
	r.committed = err == nil
	return err
}

func (r *fakeReceipts) Take(_ context.Context, _ struct{}, positions []string) ([]string, error) {
	return r.take(positions), nil
}

func applyNothing(context.Context, struct{}, []urdr.Delivery[*testv1.AccountEvent]) error { return nil }

// Committing the receipts would lose the events.
func TestApplyOnceRefusesPositionsItCannotTell(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		position string
		take     func([]string) []string
	}{
		"padded by a fixed-width column": {"e1.YQ.YQ.YQ", func(p []string) []string { return []string{p[0] + " "} }},
		"none on the event":              {"", func(p []string) []string { return p }},
	} {
		r := &fakeReceipts{take: c.take}
		var d urdr.Delivery[*testv1.AccountEvent]
		d.Position = c.position
		err := urdr.ApplyOnce(r, applyNothing)(t.Context(), []urdr.Delivery[*testv1.AccountEvent]{d})
		if err == nil || r.committed {
			t.Errorf("%s: error = %v, committed = %v; want an error and no receipt", name, err, r.committed)
		}
	}
}

func TestApplyOnceNeedsReceiptsAndAHandler(t *testing.T) {
	t.Parallel()
	for name, register := range map[string]func(){
		"no receipts": func() { urdr.ApplyOnce(nil, applyNothing) },
		"no handler":  func() { urdr.ApplyOnce[*testv1.AccountEvent](&fakeReceipts{}, nil) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			register()
		}()
	}
}
