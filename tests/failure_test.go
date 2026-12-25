package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
	"github.com/mashiro/urdr/internal/testutil/reacting"
	"github.com/mashiro/urdr/ops"
)

func TestAReactorsFailureIsRecordedUntilItPasses(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var fixed atomic.Bool
	reacting.OnEvery(urdr.NewAction(f.app, "notifier"), f.accounts, "notifier", func(context.Context, reacting.Event[*testv1.AccountEvent]) error {
		if !fixed.Load() {
			return errors.New("the mail server is down")
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	other := urdr.New(f.another())
	urdr.NewStream[Account, *testv1.AccountEvent](other, "account")
	urdr.NewAction(other, "notifier")

	res := deposits(t, f, 1)
	reactor := func() urdr.Progress {
		s, err := ops.ReadStatus(awaitCtx(t), other)
		if err != nil {
			t.Fatal(err)
		}
		return s.Groups[0]
	}
	eventually(t, "the failure is recorded", func() bool { return reactor().Err != nil })
	if p := reactor(); p.Stopped || p.Failing != endOf(t, res.Token) {
		t.Errorf("progress = %+v, want retrying the event at %s", p, endOf(t, res.Token))
	}
	fixed.Store(true)
	eventually(t, "the failure is forgotten", func() bool { return reactor().Err == nil })
}
