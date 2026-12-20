package urdr

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/trace"

	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// ClusterClient serves a fixed set of stream types through the cluster protocol.
// Implementations must support concurrent calls and check storage readiness.
type ClusterClient interface {
	urdrv1connect.ClusterServiceClient
	StreamTypes() []string
	Check(context.Context) error
}

// ClusterStatus is an optional interface a ClusterClient can implement to
// report per-subscriber delivery progress for App.Status, urdrtest.Settle,
// and OpenTelemetry lag metrics.
type ClusterStatus interface {
	SubscriberProgress(ctx context.Context, subscribers []string) ([]Progress, error)
}

// ConnectClient attaches typed handlers to a caller-owned storage client.
// Both in-process and HTTP cells support the same connected App features.
func ConnectClient(client ClusterClient, opts ...Option) *App {
	types := slices.Clone(client.StreamTypes())
	if len(types) == 0 || slices.Contains(types, "") {
		panic("urdr: empty cluster stream type")
	}
	var statusFn func(context.Context, []string) ([]Progress, error)
	if cs, ok := client.(ClusterStatus); ok {
		statusFn = cs.SubscriberProgress
	}
	cell, _ := client.(Cell)
	return New(nil, append(slices.Clip(opts), func(a *App) {
		a.remote = &remoteClient{ClusterServiceClient: client, types: types, check: client.Check, status: statusFn, cell: cell}
	})...)
}

type remoteClient struct {
	urdrv1connect.ClusterServiceClient
	types  []string
	check  func(context.Context) error
	cell   Cell
	status func(context.Context, []string) ([]Progress, error)
}

// proposalRef limits a speculative fold to the initial CAS for one stream.
type proposalRef struct{}

// proposalCommand identifies a pure command whose decision may be discarded.
type proposalCommand struct{}

// ExecuteSpeculative lets a connected App try the cached stream prefix before
// looking up an identified command. Only use a pure decision that is safe to
// discard, even on replay. A conflict refreshes the prefix. Local commands,
// commands with a loader or an expected version, and commands without a
// payload hash or state cache follow Execute.
func (c *Command[S, C]) ExecuteSpeculative(ctx context.Context, cmd C) (Result[S], error) {
	return c.Execute(context.WithValue(ctx, proposalCommand{}, c), cmd)
}

// historyPrefix scopes a lookup page to one command attempt and cache prefix.
type historyPrefix struct {
	ref   store.StreamRef
	after uint64
}

func (s *Stream[S, E]) remoteFold(ctx context.Context, id string, through uint64) (state S, version uint64, err error) {
	// Reuse only immutable events. Always ask the current owner for the
	// head, even when this process was the last writer.
	ref := s.ref(id)
	cache := s.app.cache
	keep := through == 0 && cache != nil
	var kept cachedState
	var size int64
	if keep {
		kept, _, _ = cache.get(ref)
		state, version, err = s.foldKept(id, kept)
		if err != nil {
			return state, version, err
		}
		if ctx.Value(proposalRef{}) == ref {
			return state, version, nil
		}
		// Readers may still hold this slice when concurrent folds append.
		kept.events = slices.Clip(kept.events)
		for _, e := range kept.events {
			size += eventSize(e.data)
		}
	}
	start := version
	useSnapshot := version == 0 && s.snapshotEvery > 0 && s.snapshotVersion != ""
	skipPrefetch := false
	for {
		var page *v1.ReadHistoryResponse
		if through == 0 && !skipPrefetch {
			page, _ = ctx.Value(historyPrefix{ref, version}).(*v1.ReadHistoryResponse)
		}
		if page == nil {
			req := v1.ReadHistoryRequest_builder{StreamType: s.typ, StreamId: id, AfterVersion: version, ThroughVersion: through}.Build()
			if version == 0 && useSnapshot {
				req.SetSnapshotStateVersion(s.snapshotVersion)
			}
			page, err = s.app.remote.ReadHistory(ctx, req)
			// A deletion in another App invalidates an immutable prefix.
			// Re-read from the beginning only when that prefix was refused.
			if err != nil && through == 0 && version > 0 && connect.CodeOf(err) == connect.CodeInvalidArgument {
				cache.forget(ref)
				req.SetAfterVersion(0)
				page, err = s.app.remote.ReadHistory(ctx, req)
				if err == nil && page.GetThroughVersion() == 0 {
					var empty S
					return empty, 0, nil
				}
			}
			if err != nil {
				return state, version, err
			}
		}
		if through != 0 && page.GetThroughVersion() != through || page.GetThroughVersion() < version {
			return state, version, connect.NewError(connect.CodeDataLoss, "history version changed")
		}
		through = page.GetThroughVersion()
		if page.HasSnapshot() {
			snap := page.GetSnapshot()
			if !useSnapshot || snap.GetStateVersion() != s.snapshotVersion || snap.GetVersion() <= version || snap.GetVersion() > through {
				useSnapshot = false
				skipPrefetch = true
				continue
			}
			decoded, derr := s.decodeState(snap.GetData())
			if derr != nil {
				slog.WarnContext(ctx, "urdr: ignoring remote snapshot that does not decode", "stream", ref, "err", derr)
				useSnapshot = false
				skipPrefetch = true
				continue
			}
			state = decoded
			version = snap.GetVersion()
			useSnapshot = false
			if keep {
				snapData := slices.Clone(snap.GetData())
				size = int64(len(snapData))
				if cache.fits(ref, size) {
					kept = cachedState{base: version, snapshot: snapData}
				} else {
					keep = false
					kept = cachedState{}
				}
			}
		}
		for _, record := range page.GetRecords() {
			if record.GetVersion() != version+1 || record.GetVersion() > through || record.GetStreamId() != id || record.GetStreamType() != s.typ {
				return state, version, connect.NewError(connect.CodeDataLoss, "history gap")
			}
			event, err := s.decode(store.Record{Stream: ref, Version: record.GetVersion(), Case: record.GetEvent().GetEventCase(), Data: record.GetEvent().GetData()})
			if err != nil {
				return state, version, err
			}
			if keep {
				data := record.GetEvent().GetData()
				size += eventSize(data)
				if cache.fits(ref, size) {
					// Upcasters may mutate their input. Retain the wire bytes only.
					kept.events = append(kept.events, cachedEvent{data: data})
				} else {
					keep = false
					kept = cachedState{}
				}
			}
			state = state.Apply(event)
			version++
		}
		if version == through {
			if keep && version > start {
				cache.put(ref, kept, false)
			}
			return state, version, nil
		}
		if len(page.GetRecords()) == 0 {
			return state, version, connect.NewError(connect.CodeOutOfRange, "incomplete history")
		}
	}
}

func (c *Command[S, C]) executeRemote(ctx context.Context, cmd C, refs []store.StreamRef, key string, hash []byte, expected uint64, meta store.Metadata, traceParent string, authorizeOnce bool) (Result[S], error) {
	var zero Result[S]
	staleDecides := authorizeOnce
	ephemeral := key == ""
	if ephemeral {
		key = "generated/" + NewID()
	}
	var input any
	prepared := false
	propose := len(refs) == 1 && len(hash) > 0 && c.load == nil && c.expected == nil && c.app.cache != nil && ctx.Value(proposalCommand{}) == c
	var last error
	for attempt := 0; attempt < c.app.engine.MaxAttempts; attempt++ {
		refresh := propose && attempt == 1 && connect.CodeOf(last) == connect.CodeAborted
		if attempt > 0 && !refresh && !remoteRetry(ctx, attempt) {
			return zero, ctx.Err()
		}
		foldCtx := ctx
		if propose && attempt == 0 {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			foldCtx = context.WithValue(ctx, proposalRef{}, refs[0])
		} else if len(refs) == 2 {
			if attempt > 0 || len(hash) > 0 {
				found, err := c.lookupPair(ctx, refs, key, hash, ephemeral)
				if err != nil {
					last = err
					if connect.CodeOf(err) == connect.CodeUnavailable {
						continue
					}
					return zero, err
				}
				if found.HasOutcome() {
					var empty S
					return c.atomicResult(ctx, refs, found.GetOutcome(), empty, attempt)
				}
			}
		} else if attempt > 0 || len(hash) > 0 {
			req := c.remoteLookupRequest(refs[0], key, hash, ephemeral, expected)
			lookup, err := c.app.remote.LookupDecision(ctx, req)
			if err != nil && req.GetHistoryAfterVersion() > 0 && connect.CodeOf(err) == connect.CodeInvalidArgument {
				c.app.cache.forget(refs[0])
				req.SetHistoryAfterVersion(0)
				lookup, err = c.app.remote.LookupDecision(ctx, req)
			}
			if err != nil {
				last = err
				if connect.CodeOf(err) == connect.CodeUnavailable {
					continue
				}
				return zero, err
			}
			if lookup.HasOutcome() {
				var empty S
				return c.remoteResult(ctx, refs, lookup.GetOutcome(), empty, attempt, nil)
			}
			if req.HasHistoryAfterVersion() && lookup.HasHistory() {
				foldCtx = context.WithValue(ctx, historyPrefix{refs[0], req.GetHistoryAfterVersion()}, lookup.GetHistory())
			}
		}
		if authorizeOnce {
			if err := c.authorized(ctx, cmd); err != nil {
				return zero, err
			}
			authorizeOnce = false
		}
		if !prepared && c.load != nil {
			var err error
			input, err = c.load(ctx, cmd)
			if err != nil {
				return zero, err
			}
			prepared = true
		}
		state, versions, _, err := c.fold(foldCtx, nil, refs, nil, true)
		if err != nil {
			last = err
			if connect.CodeOf(err) == connect.CodeUnavailable {
				continue
			}
			return zero, err
		}
		req := v1.CommitDecisionRequest_builder{
			StreamType:       refs[0].Type,
			StreamId:         refs[0].ID,
			ExpectedVersion:  versions[0],
			Command:          c.name,
			CommandId:        key,
			Payload:          hash,
			RunId:            meta.RunID,
			CausedBy:         meta.CausedBy,
			CorrelationId:    meta.CorrelationID,
			Actor:            meta.Actor,
			TraceParent:      traceParent,
			EphemeralOutcome: ephemeral,
		}.Build()
		var next S
		var events [][]store.NewEvent
		if expected != 0 && versions[0] != expected {
			if !staleDecides {
				return zero, connect.NewError(connect.CodeAborted, "unexpected stream version")
			}
			err = connect.Errorf(connect.CodeFailedPrecondition, "%s is at version %d, not %d", refs[0], versions[0], expected)
		} else {
			events, next, err = c.decide(ctx, state, cmd, input)
		}
		var snaps []store.SnapshotWrite
		if err != nil {
			rej := engine.Rejection(err)
			if !engine.IsDecision(rej.Code()) {
				// The proposed state may be stale, even on a retry of a saved command.
				if propose && attempt == 0 {
					propose = false
					attempt--
					continue
				}
				return zero, rej
			}
			data, err := engine.MarshalRejection(rej)
			if err != nil {
				return zero, err
			}
			req.SetRejection(data)
		}
		if len(refs) == 2 || (len(c.app.uniques) > 0 && len(events) > 0) {
			atomic, err := c.atomicRequest(req, refs, versions, events, next)
			if err != nil {
				return zero, err
			}
			if atomic != nil {
				out, err := c.app.remote.cell.CommitAtomic(ctx, atomic)
				if err != nil {
					last = err
					if connect.CodeOf(err) == connect.CodeAborted || connect.CodeOf(err) == connect.CodeUnavailable {
						continue
					}
					return zero, err
				}
				return c.atomicResult(ctx, refs, out, next, attempt)
			}
		}
		if len(events) > 0 {
			snaps = c.setRemoteEvents(req, refs, versions, events[0], next)
		}
		out, err := c.app.remote.CommitDecision(ctx, req)
		if err != nil {
			last = err
			if connect.CodeOf(err) == connect.CodeAborted || connect.CodeOf(err) == connect.CodeUnavailable {
				continue
			}
			return zero, err
		}
		c.app.cache.recordRemoteCommit(refs[0], versions[0], req, out, snaps)
		return c.remoteResult(ctx, refs, out, next, attempt, nil)
	}
	return zero, last
}

func (c *Command[S, C]) remoteLookupRequest(ref store.StreamRef, key string, hash []byte, ephemeral bool, expected uint64) *v1.LookupDecisionRequest {
	req := v1.LookupDecisionRequest_builder{
		StreamType: ref.Type, StreamId: ref.ID, Command: c.name,
		CommandId: key, Payload: hash, EphemeralOutcome: ephemeral,
	}.Build()
	if c.load != nil || expected != 0 {
		return req
	}
	after := c.app.cache.prefixVersion(ref)
	req.SetHistoryAfterVersion(after)
	if after == 0 && len(c.kept) > 0 {
		if sv := c.kept[0].snapshotStateVersion(); sv != "" {
			req.SetSnapshotStateVersion(sv)
		}
	}
	return req
}

func (c *Command[S, C]) setRemoteEvents(req *v1.CommitDecisionRequest, refs []store.StreamRef, versions []uint64, events []store.NewEvent, next S) []store.SnapshotWrite {
	var batch []*v1.DecidedEvent
	for _, e := range events {
		batch = append(batch, v1.DecidedEvent_builder{EventCase: e.Case, Data: e.Data}.Build())
	}
	req.SetEvents(batch)
	if len(batch) == 0 {
		return nil
	}
	snaps := c.snapshot(refs, versions, []uint64{versions[0] + uint64(len(batch))}, next)
	if len(snaps) > 0 {
		req.SetSnapshot(v1.StreamSnapshot_builder{
			StateVersion: snaps[0].StateVersion,
			Version:      snaps[0].Snapshot.Version,
			Data:         snaps[0].Snapshot.Data,
		}.Build())
	}
	return snaps
}

func (cache *stateCache) recordRemoteCommit(ref store.StreamRef, before uint64, req *v1.CommitDecisionRequest, out *v1.CommitDecisionResponse, snaps []store.SnapshotWrite) {
	// A replay belongs to another decision. Only cache our own committed state.
	if cache == nil || out.GetReplayed() || len(out.GetRejection()) > 0 {
		return
	}
	events := req.GetEvents()
	if len(events) == 0 || out.GetVersion() != before+uint64(len(events)) {
		return
	}
	if len(snaps) > 0 {
		for _, w := range snaps {
			if cache.fits(w.Stream, int64(len(w.Snapshot.Data))) {
				cache.put(w.Stream, cachedState{base: w.Snapshot.Version, snapshot: slices.Clone(w.Snapshot.Data)}, false)
			}
		}
		return
	}
	appended := make([]store.Record, len(events))
	for i, e := range events {
		appended[i] = store.Record{
			Stream:  ref,
			Version: before + uint64(i) + 1,
			Case:    e.GetEventCase(),
			Data:    e.GetData(),
		}
	}
	cache.appended(ref, appended)
}

func (c *Command[S, C]) remoteResult(ctx context.Context, refs []store.StreamRef, out *v1.CommitDecisionResponse, next S, attempt int, versions []uint64) (Result[S], error) {
	if versions == nil {
		versions = []uint64{out.GetVersion()}
	}
	var zero Result[S]
	var err error
	if len(out.GetRejection()) > 0 {
		rejection, err := engine.UnmarshalRejection(out.GetRejection())
		if err != nil {
			return zero, err
		}
		return zero, rejection
	}
	if out.GetReplayed() {
		// A lost response can be recovered while the new owner is still
		// catching up. Retry only the pinned read within the original budget.
		for {
			next, _, _, err = c.fold(ctx, nil, refs, versions, true)
			if err == nil {
				break
			}
			attempt++
			if connect.CodeOf(err) != connect.CodeUnavailable || attempt >= c.app.engine.MaxAttempts {
				return zero, err
			}
			if !remoteRetry(ctx, attempt) {
				return zero, ctx.Err()
			}
		}
	}
	return result(engine.Result[S]{Streams: refs, Versions: versions, Token: out.GetToken(), State: next}), nil
}

func remotePause(ctx context.Context) bool { return remoteRetry(ctx, 1) }

func remoteRetry(ctx context.Context, attempt int) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(time.Duration(min(attempt, 4)) * 30 * time.Millisecond):
		return true
	}
}

func (c *remoteClient) await(ctx context.Context, name, token string) error {
	for {
		res, err := c.Passed(ctx, v1.PassedRequest_builder{Subscriber: name, Token: token}.Build())
		if err != nil && connect.CodeOf(err) != connect.CodeUnavailable {
			return err
		}
		if res.GetPassed() {
			return nil
		}
		if !remotePause(ctx) {
			return ctx.Err()
		}
	}
}

func (a *App) runRemote(ctx context.Context, c *runConfig) {
	if a.remote.cell != nil {
		seeds := &seeding{app: a}
		for _, r := range a.reactors {
			if c.runs(r.asFollower()) {
				seeds.reactors = append(seeds.reactors, r)
			}
		}
		if !seeds.once(ctx) {
			return
		}
	}
	var wg sync.WaitGroup
	if a.remote.cell != nil {
		wg.Go(func() { a.runCellRequests(ctx, c) })
		wg.Go(func() { a.record(ctx, nil) })
	}
	if a.remote.cell != nil && c.runs(Schedules) && len(a.commands) > 0 {
		wg.Go(func() { a.runCellTimers(ctx) })
	}
	for _, r := range a.reactors {
		if !c.runs(r.asFollower()) || (len(r.handlers) == 0 && a.remote.cell == nil) {
			continue
		}
		for range r.workers {
			wg.Go(func() {
				var lastWarn time.Time
				fails := 0
				for ctx.Err() == nil {
					if err := r.pull(ctx); err != nil {
						if ctx.Err() != nil {
							return
						}
						fails++
						if now := time.Now(); lastWarn.IsZero() || now.Sub(lastWarn) >= 10*time.Second {
							slog.WarnContext(ctx, "urdr: remote observer failed; retrying", "reactor", r.name, "err", err)
							lastWarn = now
						}
						if !remoteRetry(ctx, fails) {
							return
						}
						continue
					}
					fails = 0
					lastWarn = time.Time{}
				}
			})
		}
	}
	<-ctx.Done()
	wg.Wait()
}

func (s *Stream[S, E]) remoteHistory(ctx context.Context, id string, from uint64, r store.Range) (HistoryPage[E], error) {
	page := HistoryPage[E]{Next: from}
	want := r.Limit
	var events []Envelope[E]
	if r.Newest {
		cursor := r.Before
		for {
			remaining := want - len(events)
			if remaining <= 0 {
				break
			}
			res, err := s.app.remote.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{
				StreamType:    s.typ,
				StreamId:      id,
				BeforeVersion: cursor,
				Limit:         uint32(min(remaining, 256)),
				Reverse:       true,
			}.Build())
			if err != nil {
				return HistoryPage[E]{}, err
			}
			recs := res.GetRecords()
			for _, rec := range recs {
				if rec.GetStreamId() != id || rec.GetStreamType() != s.typ {
					return HistoryPage[E]{}, connect.NewError(connect.CodeDataLoss, "history stream mismatch")
				}
				record, err := celltail.Decode(rec, nil)
				if err != nil {
					return HistoryPage[E]{}, err
				}
				ev, err := s.decode(record)
				if err != nil {
					return HistoryPage[E]{}, engine.Failure(err)
				}
				events = append(events, envelope(record, ev))
			}
			page.More = res.GetMore()
			if !res.GetMore() || len(recs) == 0 || len(events) >= want {
				break
			}
			cursor = recs[len(recs)-1].GetVersion()
		}
		page.Events = events
		if n := len(page.Events); n > 0 {
			page.Next = page.Events[n-1].Version
		}
		return page, nil
	}

	cursor := r.After
	for {
		reqLimit := uint32(256)
		if want > 0 {
			remaining := want - len(events)
			if remaining <= 0 {
				break
			}
			reqLimit = uint32(min(remaining, 256))
		}
		res, err := s.app.remote.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{
			StreamType:   s.typ,
			StreamId:     id,
			AfterVersion: cursor,
			Limit:        reqLimit,
		}.Build())
		if err != nil {
			return HistoryPage[E]{}, err
		}
		recs := res.GetRecords()
		for _, rec := range recs {
			if rec.GetStreamId() != id || rec.GetStreamType() != s.typ {
				return HistoryPage[E]{}, connect.NewError(connect.CodeDataLoss, "history stream mismatch")
			}
			record, err := celltail.Decode(rec, nil)
			if err != nil {
				return HistoryPage[E]{}, err
			}
			ev, err := s.decode(record)
			if err != nil {
				return HistoryPage[E]{}, engine.Failure(err)
			}
			events = append(events, envelope(record, ev))
		}
		page.More = res.GetMore()
		if !res.GetMore() || len(recs) == 0 || (want > 0 && len(events) >= want) {
			break
		}
		cursor = recs[len(recs)-1].GetVersion()
	}
	page.Events = events
	if n := len(page.Events); n > 0 {
		page.Next = page.Events[n-1].Version
	}
	return page, nil
}

func (s *Stream[S, E]) remoteReplayBatch(ctx context.Context, apply func(context.Context, []Delivery[E]) error) error {
	maxAttempts := max(s.app.engine.MaxAttempts, 8)
	var captured *v1.CaptureReplayResponse
	var err error
	for attempt := 1; ; attempt++ {
		captured, err = s.app.remote.CaptureReplay(ctx, v1.CaptureReplayRequest_builder{StreamType: s.typ}.Build())
		if err == nil {
			break
		}
		if connect.CodeOf(err) != connect.CodeUnavailable || attempt >= maxAttempts || !remoteRetry(ctx, attempt) {
			return err
		}
	}
	for _, cut := range captured.GetCuts() {
		after := ""
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			var res *v1.ReadReplayResponse
			for attempt := 1; ; attempt++ {
				res, err = s.app.remote.ReadReplay(ctx, v1.ReadReplayRequest_builder{
					StreamType:    s.typ,
					Source:        cut.GetSource(),
					Shard:         cut.GetShard(),
					AfterPosition: after,
					EndPosition:   cut.GetEndPosition(),
					Limit:         engine.BatchSize,
				}.Build())
				if err == nil {
					break
				}
				if connect.CodeOf(err) != connect.CodeUnavailable || attempt >= maxAttempts || !remoteRetry(ctx, attempt) {
					return err
				}
			}
			recs := res.GetRecords()
			if len(recs) > 0 {
				batch := make([]Delivery[E], 0, len(recs))
				for _, rec := range recs {
					if rec.GetStreamType() != s.typ {
						continue
					}
					record, err := celltail.Decode(rec, nil)
					if err != nil {
						return err
					}
					ev, err := s.decode(record)
					if err != nil {
						return err
					}
					batch = append(batch, Delivery[E]{Envelope: envelope(record, ev)})
				}
				if len(batch) > 0 {
					if err := apply(ctx, batch); err != nil {
						return err
					}
				}
			}
			if res.GetDone() {
				break
			}
			next := res.GetNextPosition()
			if next == "" || next == after {
				return connect.NewError(connect.CodeDataLoss, "replay made no progress")
			}
			after = next
		}
	}
	return nil
}

const remoteGrantRenewTimeout = 3 * time.Second

var (
	remoteGrantLease         = 10 * time.Second
	remoteGrantRenewInterval = 4 * time.Second
	remoteGrantRetryDelay    = 500 * time.Millisecond
	remoteGrantMaxDuration   = 5 * time.Minute

	errGrantExpired = errors.New("urdr: delivery grant expired")
	errGrantTooLong = errors.New("urdr: delivery grant exceeded maximum duration")
)

func (r *Reactor) startGrantRenewal(parent context.Context, grantMu *sync.Mutex, grantID *string, cancelBatch context.CancelFunc, onFatal func(error)) func() {
	interval := remoteGrantRenewInterval
	if interval <= 0 {
		return func() {}
	}
	lease := remoteGrantLease
	leaseMargin := min(time.Second, lease/5)
	deadlineDur := lease - leaseMargin
	if deadlineDur <= 0 {
		deadlineDur = lease
	}
	maxDur := remoteGrantMaxDuration
	retryDelay := remoteGrantRetryDelay
	if retryDelay <= 0 {
		retryDelay = 500 * time.Millisecond
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	stopped := false
	grantDeadline := time.Now().Add(deadlineDur)
	renewCtx, stopRPC := context.WithCancel(parent)
	var renewTimer, deadlineTimer, maxTimer *time.Timer
	stopTimersLocked := func() {
		stopped = true
		if renewTimer != nil {
			renewTimer.Stop()
		}
		if deadlineTimer != nil {
			deadlineTimer.Stop()
		}
		if maxTimer != nil {
			maxTimer.Stop()
		}
	}
	abort := func(err error) {
		mu.Lock()
		if stopped {
			mu.Unlock()
			return
		}
		stopTimersLocked()
		mu.Unlock()
		if onFatal != nil {
			onFatal(err)
		}
		cancelBatch()
	}

	var schedule func(delay time.Duration)
	// schedule must be called with mu held.
	schedule = func(delay time.Duration) {
		if delay < 0 {
			delay = 0
		}
		renewTimer = time.AfterFunc(delay, func() {
			mu.Lock()
			if stopped {
				mu.Unlock()
				return
			}
			wg.Add(1)
			mu.Unlock()
			defer wg.Done()

			started := time.Now()
			grantMu.Lock()
			cur := *grantID
			grantMu.Unlock()
			rpcCtx, cancelRPC := context.WithTimeout(renewCtx, remoteGrantRenewTimeout)
			res, err := r.app.remote.RenewGrant(rpcCtx, v1.RenewGrantRequest_builder{
				Subscriber: r.name,
				GrantId:    cur,
			}.Build())
			cancelRPC()
			if err == nil {
				if next := res.GetGrantId(); next != "" {
					grantMu.Lock()
					*grantID = next
					grantMu.Unlock()
				}
				mu.Lock()
				if stopped || renewCtx.Err() != nil {
					mu.Unlock()
					return
				}
				grantDeadline = started.Add(deadlineDur)
				rem := time.Until(grantDeadline)
				if rem <= 0 {
					stopTimersLocked()
					mu.Unlock()
					if onFatal != nil {
						onFatal(errGrantExpired)
					}
					cancelBatch()
					return
				}
				if deadlineTimer != nil {
					deadlineTimer.Reset(rem)
				}
				schedule(min(interval, rem))
				mu.Unlock()
				return
			}
			if connect.CodeOf(err) == connect.CodeAborted {
				abort(err)
				return
			}
			mu.Lock()
			if stopped || renewCtx.Err() != nil {
				mu.Unlock()
				return
			}
			rem := time.Until(grantDeadline)
			if rem <= 0 {
				stopTimersLocked()
				mu.Unlock()
				if onFatal != nil {
					onFatal(errGrantExpired)
				}
				cancelBatch()
				return
			}
			schedule(min(retryDelay, rem))
			mu.Unlock()
		})
	}
	mu.Lock()
	deadlineTimer = time.AfterFunc(deadlineDur, func() { abort(errGrantExpired) })
	if maxDur > 0 {
		maxTimer = time.AfterFunc(maxDur, func() { abort(errGrantTooLong) })
	}
	schedule(min(interval, deadlineDur))
	mu.Unlock()
	return func() {
		mu.Lock()
		stopTimersLocked()
		mu.Unlock()
		stopRPC()
		wg.Wait()
	}
}

func (r *Reactor) pull(ctx context.Context) error {
	c := r.app.remote
	batch, err := c.Pull(ctx, v1.PullRequest_builder{Subscriber: r.name}.Build())
	if err != nil {
		return err
	}
	if batch.GetGrantId() == "" {
		remotePause(ctx)
		return nil
	}
	var records []store.Record
	for _, rec := range batch.GetRecords() {
		record, err := celltail.Decode(rec, c.types)
		if err != nil {
			return err
		}
		records = append(records, record)
	}
	var grantMu sync.Mutex
	grantID := batch.GetGrantId()
	batchCtx, cancelBatch := context.WithCancel(ctx)
	defer cancelBatch()
	var fatalErr atomic.Pointer[error]
	stopRenew := r.startGrantRenewal(ctx, &grantMu, &grantID, cancelBatch, func(err error) {
		if err != nil {
			fatalErr.CompareAndSwap(nil, &err)
		}
	})
	defer stopRenew()
	var runErr error
	var forget []cellCleanup
	if len(records) > 0 && c.cell != nil {
		forget, runErr = r.deliverCell(batchCtx, records)
	} else if len(records) > 0 {
		if r.relay != nil || r.batch != nil {
			_, runErr = r.runRemoteBatch(batchCtx, records)
			r.setErr(workerShard{records[0].Source, records[0].Shard}, runErr)
		} else {
			for _, rec := range records {
				if err := r.observeRemote(batchCtx, rec); err != nil {
					r.setErr(workerShard{rec.Source, rec.Shard}, err)
					runErr = err
					break
				}
				r.setErr(workerShard{rec.Source, rec.Shard}, nil)
			}
		}
	}
	stopRenew()
	cancelBatch()
	if f := fatalErr.Load(); f != nil {
		if len(records) > 0 {
			r.setErr(workerShard{records[0].Source, records[0].Shard}, *f)
		}
		if runErr == nil || errors.Is(runErr, context.Canceled) {
			return *f
		}
	}
	if runErr != nil {
		return runErr
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	grantMu.Lock()
	finalGrantID := grantID
	grantMu.Unlock()
	_, err = c.Ack(ctx, v1.AckRequest_builder{Subscriber: r.name, GrantId: finalGrantID}.Build())
	if err == nil {
		for _, item := range forget {
			clean := cellstate.ForgetSteps
			if item.skipped {
				clean = cellstate.ForgetRetry
			}
			if e := clean(ctx, c.cell, r.name, item.position); e != nil {
				return e
			}
		}
	}
	return err
}

func (r *Reactor) runRemoteBatch(ctx context.Context, records []store.Record) (int, error) {
	var n int
	var err error
	var incomplete string
	if r.relay != nil {
		n, _, err = r.relay.batch()(ctx, records, nil)
		incomplete = "urdr: remote relay did not publish all records"
	} else {
		n, _, err = r.batch(ctx, nil, records, nil)
		incomplete = "urdr: remote batch observer did not consume all records"
	}
	if err == nil && n != len(records) {
		return n, errors.New(incomplete)
	}
	return n, err
}

func (r *Reactor) observeRemote(ctx context.Context, rec store.Record) (err error) {
	handlers := r.handlers[rec.Stream.Type]
	if len(handlers) == 0 {
		return nil
	}
	t := r.app.telemetry
	who := reactorAttrs(r)
	ctx, links := continuing(ctx, rec.TraceContext)
	ctx, span := t.tracer.Start(ctx, "urdr.observe "+r.name, trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...),
		trace.WithAttributes(append(who, streamAttr(rec.Stream.String()), eventAttr(rec), eventKeyAttr(rec.Key()))...))
	defer func() { t.endReaction(ctx, span, who, 1, err) }()
	c := &cause{eventRecord: rec, reactor: r.name, key: rec.Key(), storedAt: storedAt(rec), origin: following(rec), app: r.app}
	ctx = withOrigin(ctx, c.origin)
	for _, h := range handlers {
		if err = h(ctx, rec, c); err != nil {
			return engine.ApplyError{Key: rec.Key(), Err: err}
		}
	}
	return nil
}

func checkEndpoint(ctx context.Context, client *http.Client, endpoint string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/readyz", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return connect.NewError(connect.CodeUnavailable, "storage endpoint unavailable")
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return connect.NewError(connect.CodeUnavailable, "storage endpoint not ready")
	}
	return nil
}

func (r *Reactor) pauseRemote(ctx context.Context, paused bool) error {
	if r.app.remote.cell == nil {
		return singleStoreError()
	}
	_, err := r.app.remote.cell.PauseSubscriber(ctx, v1.PauseSubscriberRequest_builder{Subscriber: r.name, Paused: paused, Actor: ActorFrom(ctx)}.Build())
	return err
}
