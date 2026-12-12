package urdr_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/mashiro/urdr"
	testv1 "github.com/mashiro/urdr/internal/gen/urdrtest/v1"
)

func TestAReactorsFailureIsRecordedUntilItPasses(t *testing.T) {
	t.Parallel()
	f := newFixture(t)
	var fixed atomic.Bool
	urdr.React(urdr.NewReactor(f.app, "notifier"), f.accounts, func(context.Context, urdr.Reaction[*testv1.AccountEvent]) error {
		if !fixed.Load() {
			return errors.New("the mail server is down")
		}
		return nil
	})
	f.migrate(t)
	run(t, f.app)
	other := urdr.New(f.another())
	urdr.NewStream[Account, *testv1.AccountEvent](other, "account")
	urdr.NewReactor(other, "notifier")

	res := deposits(t, f, 1)
	reactor := func() urdr.Progress {
		s, err := other.Status(awaitCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		return s.Reactors[0]
	}
	eventually(t, "the failure is recorded", func() bool { return reactor().Err != nil })
	if p := reactor(); p.Stopped || p.Failing.String() != localToken(res.Token) {
		t.Errorf("progress = %+v, want retrying the event at %s", p, res.Token)
	}
	fixed.Store(true)
	eventually(t, "the failure is forgotten", func() bool { return reactor().Err == nil })
}
