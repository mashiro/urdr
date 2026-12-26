package foundationdb

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

// unresolved is what the transactions of this process failed with.
var unresolved failures

// failures logs why the database did not run a transaction. The caller only
// learns that the outcome is not known. An outage fails many at once, so each
// cause is logged at most once a second.
type failures struct {
	mu   sync.Mutex
	seen map[int]*failure
}

type failure struct {
	logged   time.Time
	unlogged int
}

func (f *failures) log(ctx context.Context, err fdb.Error) {
	now := time.Now()
	f.mu.Lock()
	if f.seen == nil {
		f.seen = map[int]*failure{}
	}
	last := f.seen[err.Code]
	if last == nil {
		last = &failure{}
		f.seen[err.Code] = last
	}
	if !last.logged.IsZero() && now.Sub(last.logged) < time.Second {
		last.unlogged++
		f.mu.Unlock()
		return
	}
	unlogged := last.unlogged
	*last = failure{logged: now}
	f.mu.Unlock()
	slog.WarnContext(ctx, "foundationdb: a transaction failed and its outcome is not known", "code", err.Code, "err", err, "unlogged", unlogged)
}
