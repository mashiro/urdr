package cellatomic_test

import (
	"context"
	"errors"
	"testing"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/cellatomic"
)

func TestRefusalAsksTheStorageOnlyAboutEpochs(t *testing.T) {
	unavailable := connect.NewError(connect.CodeUnavailable, "no connection")
	for name, tc := range map[string]struct {
		err  error
		asks bool
	}{
		"another epoch":        {cellatomic.OtherEpoch(), true},
		"a token of another":   {cellatomic.TokenRestored(), true},
		"an expired token":     {cellatomic.TokenExpired(), true},
		"a malformed position": {connect.NewError(connect.CodeInvalidArgument, "invalid position for cell"), false},
		"a deleted stream":     {cellatomic.Deleted(), false},
	} {
		for _, current := range []error{nil, cellatomic.Restored(), unavailable} {
			calls := 0
			got := cellatomic.Refusal(t.Context(), tc.err, func(context.Context) error { calls++; return current })
			want := tc.err
			if tc.asks && current != nil {
				want = current
			}
			if !errors.Is(got, want) || (calls == 1) != tc.asks || calls > 1 {
				t.Errorf("%s, and the storage says %v: %v after %d calls, want %v", name, current, got, calls, want)
			}
		}
	}
	if err := cellatomic.OtherEpoch(); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Error(err)
	}
}
