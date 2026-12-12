package urdr

import (
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/mashiro/urdr/store"
)

const reportEvery = time.Minute

type timedFailure struct {
	key store.EventKey
	at  time.Time
}

type reporter struct {
	store     store.Store
	telemetry telemetry
	name      string
	reactor   string
	who       []attribute.KeyValue

	mu   sync.Mutex
	last map[int16]timedFailure
}

func (r *reporter) report(ctx context.Context, key store.EventKey, err error, stopped bool) (f store.Failure, paused, ok bool) {
	r.mu.Lock()
	if last := r.last[key.Shard]; !stopped && last.key == key && time.Since(last.at) < reportEvery {
		r.mu.Unlock()
		return store.Failure{}, false, false
	}
	r.mu.Unlock()

	ctx, end := r.telemetry.startRoot(ctx, "urdr.report "+r.name, append(slices.Clone(r.who), eventKeyAttr(key), attribute.Bool("urdr.stopped", stopped))...)
	f, paused, werr := r.store.ReportFailure(ctx, r.reactor, store.Failure{Name: r.name, Key: key, Error: err.Error(), Stopped: stopped})
	end(werr)
	if werr != nil {
		if ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: recording a failure failed", "name", r.name, "err", werr)
		}
		return store.Failure{}, false, false
	}
	if paused {
		r.passed(key.Shard)
		return store.Failure{}, true, true
	}
	r.mu.Lock()
	if r.last == nil {
		r.last = map[int16]timedFailure{}
	}
	r.last[key.Shard] = timedFailure{key: key, at: time.Now()}
	r.mu.Unlock()
	return f, false, true
}

func (r *reporter) passed(shard int16) {
	r.mu.Lock()
	delete(r.last, shard)
	r.mu.Unlock()
}
