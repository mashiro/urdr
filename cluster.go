package urdr

import (
	"context"
	"maps"
	"slices"
	"sync"

	"connectrpc.com/connect/v2"

	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// NewCluster registers one application over independent source logs.
// Commands and stream reads route by stream ID. Observe and ObserveBatch
// follow every attached source, including those added while Run is active.
func NewCluster(c store.Cluster, opts ...Option) *App {
	if c == nil {
		panic("urdr: missing cluster")
	}
	return newApp(nil, c, opts...)
}

// sourceEngine keeps turns, shard heads, notifications and local progress
// separate even when two logs have exactly the same shard and sequence.
func (a *App) sourceEngine(source string, db store.Store) *engine.Engine {
	if e, ok := a.engines.Load(source); ok {
		return e.(*engine.Engine)
	}
	e := engine.New(db)
	e.MaxAttempts, e.Retention, e.Tracer = a.engine.MaxAttempts, a.engine.Retention, a.engine.Tracer
	if a.tracerProvider != nil {
		db.Trace(a.tracerProvider)
	}
	actual, _ := a.engines.LoadOrStore(source, e)
	return actual.(*engine.Engine)
}

func (a *App) owner(ref store.StreamRef) (*engine.Engine, error) {
	if a.cluster == nil {
		return a.engine, nil
	}
	id, db, err := a.cluster.Owner(ref)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, "stream owner unavailable").WithCause(err)
	}
	return a.sourceEngine(id, db), nil
}

// A fence can trip after routing, even on an otherwise healthy database.
// Leave retry policy to the caller, which knows the command identity.
func (a *App) ownerError(db store.Store, err error) error {
	if a.cluster != nil && db.IsTransient(err) {
		return connect.NewError(connect.CodeUnavailable, "stream owner unavailable").WithCause(err)
	}
	return err
}

func (a *App) tokenEngine(token string) (*engine.Engine, error) {
	if a.cluster == nil {
		return a.engine, nil
	}
	id, _, err := store.PositionSource(token)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, "invalid position").WithCause(err)
	}
	if e, ok := a.engines.Load(id); ok {
		return e.(*engine.Engine), nil
	}
	sources, _ := a.cluster.Sources()
	db, ok := sources[id]
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, "unknown position source")
	}
	return a.sourceEngine(id, db), nil
}

type sourceLog struct {
	id string
	db store.Store
}

// logs snapshots membership for explicit administrative reads and replay.
func (a *App) logs() []sourceLog {
	if a.cluster == nil {
		return []sourceLog{{db: a.engine.Store}}
	}
	sources, _ := a.cluster.Sources()
	logs := make([]sourceLog, 0, len(sources))
	for _, id := range slices.Sorted(maps.Keys(sources)) {
		logs = append(logs, sourceLog{id, sources[id]})
	}
	return logs
}

func (a *App) runCluster(ctx context.Context, c *runConfig) {
	var wg sync.WaitGroup
	defer wg.Wait()
	started := map[string]bool{}
	for {
		sources, changed := a.cluster.Sources()
		for source, db := range sources {
			if !started[source] {
				started[source] = true
				wg.Go(func() { a.runSource(ctx, c, source, a.sourceEngine(source, db)) })
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-changed:
		}
	}
}

func (a *App) singleStore(feature string) {
	if a.cluster != nil || a.remote != nil {
		panic("urdr: " + feature + " requires a single store")
	}
}

func singleStoreError() error {
	return connect.NewError(connect.CodeFailedPrecondition, "operation requires a single store")
}
