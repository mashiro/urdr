package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// A round is run once more for a statement that failed for what it is, and
// not for another transaction's sake or because the round's context ended.
func TestARoundIsRunAgainForAStatementThatFails(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		err  error
		runs int
	}{
		{"refused", keptFailure{&pgconn.PgError{Code: "23505"}}, 2},
		{"not sent", keptFailure{errors.New("unable to encode an argument")}, 2},
		{"another transaction's", keptFailure{&pgconn.PgError{Code: "40001"}}, 1},
		{"cancelled", keptFailure{context.Canceled}, 1},
		{"out of time", keptFailure{context.DeadlineExceeded}, 1},
		{"the handler's", errors.New("handler"), 1},
	} {
		runs := 0
		err := runApplied(func(sent bool) error {
			runs++
			if sent != (runs == 2) {
				t.Errorf("%s: run %d sent = %v", c.name, runs, sent)
			}
			return c.err
		})
		if runs != c.runs || !errors.Is(err, c.err) {
			t.Errorf("%s: %d runs, %v; want %d runs and the round's error", c.name, runs, err, c.runs)
		}
	}
}
