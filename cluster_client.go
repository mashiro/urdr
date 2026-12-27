package urdr

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"go.opentelemetry.io/otel/metric"

	v1 "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/celltail"
	"github.com/mashiro/urdr/internal/decision"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/store"
)

// proposalRef limits a speculative fold to the initial CAS for one stream.
type proposalRef struct{}

// proposalCommand identifies a pure command whose decision may be discarded.
type proposalCommand struct{}

// ExecuteSpeculative lets an App try the cached stream prefix before
// looking up an identified command. Only use a pure decision that is safe to
// discard, even on replay. A conflict refreshes the prefix. Commands with
// a loader or an expected version, and commands without a payload hash
// or state cache follow Execute.
func (c *Command[S, C]) ExecuteSpeculative(ctx context.Context, cmd C) (Result[S], error) {
	return c.Execute(context.WithValue(ctx, proposalCommand{}, c), cmd)
}

// historyPrefix scopes a lookup page to one command attempt and cache prefix.
type historyPrefix struct {
	ref   store.StreamRef
	after uint64
}

// keptBefore returns the longest prefix that is kept of the stream up to the
// version through.
func (s *Stream[S, E]) keptBefore(ref store.StreamRef, through uint64) (longest cachedState, ok bool) {
	cache := s.app.cache
	for _, key := range []store.StreamRef{ref, pinnedRef(ref)} {
		kept, found := cache.get(key)
		if !found {
			continue
		}
		if kept.base > through {
			if key != ref {
				// It would keep this older read from being kept.
				cache.forget(key)
			}
			continue
		}
		kept.events = kept.events[:min(uint64(len(kept.events)), through-kept.base)]
		if !ok || kept.version() > longest.version() {
			longest, ok = kept, true
		}
	}
	if s.snapshotEvery > 0 && longest.version()+max(s.snapshotEvery, 256) < through {
		// More than a page is missing, and a stored snapshot may be closer.
		return cachedState{}, false
	}
	return longest, ok
}

func (s *Stream[S, E]) remoteFold(ctx context.Context, id string, through uint64) (state S, version uint64, seen caseSet, cached bool, err error) {
	defer func() { err = undecided(err) }()
	// Reuse only immutable events. Always ask the current owner for the
	// head, even when this process was the last writer.
	ref := s.ref(id)
	cache := s.app.cache
	keep := cache != nil
	key := ref
	var kept cachedState
	var size int64
	if keep {
		if through == 0 {
			kept, cached = cache.get(ref)
		} else {
			key = pinnedRef(ref)
			kept, cached = s.keptBefore(ref, through)
		}
		state, version, seen, err = s.foldKept(id, kept)
		if err != nil && through != 0 {
			// The stored events may do where the kept snapshot does not decode.
			var empty S
			kept, cached, state, version, seen, err = cachedState{}, false, empty, 0, nil, nil
		}
		if err != nil {
			return state, version, seen, cached, err
		}
		if through == 0 && ctx.Value(proposalRef{}) == ref {
			return state, version, seen, cached, nil
		}
		// Readers may still hold this slice when concurrent folds append.
		kept.events = slices.Clip(kept.events)
		for _, e := range kept.events {
			size += eventSize(e.data)
		}
	}
	start := version
	useSnapshot := version == 0 && s.snapshotEvery > 0
	skipPrefetch := false
	for {
		var page *v1.ReadHistoryResponse
		if through == 0 && !skipPrefetch {
			page, _ = ctx.Value(historyPrefix{ref, version}).(*v1.ReadHistoryResponse)
		}
		if page == nil {
			req := v1.ReadHistoryRequest_builder{StreamType: s.typ, StreamId: id, AfterVersion: version, ThroughVersion: through}.Build()
			if version == 0 && useSnapshot {
				req.SetSnapshotStateVersion(s.snapshotName())
			}
			page, err = s.app.cell.ReadHistory(ctx, req)
			// A deletion in another App invalidates an immutable prefix.
			// Re-read from the beginning only when that prefix was refused.
			if err != nil && through == 0 && version > 0 && connect.CodeOf(err) == connect.CodeInvalidArgument {
				cache.forget(ref)
				req.SetAfterVersion(0)
				page, err = s.app.cell.ReadHistory(ctx, req)
				if err == nil && page.GetThroughVersion() == 0 {
					var empty S
					return empty, 0, nil, false, nil
				}
			}
			if err != nil {
				return state, version, seen, cached, err
			}
		}
		if through != 0 && page.GetThroughVersion() != through || page.GetThroughVersion() < version {
			return state, version, seen, cached, connect.NewError(connect.CodeDataLoss, "history version changed")
		}
		through = page.GetThroughVersion()
		if page.HasSnapshot() {
			snap := page.GetSnapshot()
			if !useSnapshot || snap.GetStateVersion() != s.snapshotName() || snap.GetVersion() <= version || snap.GetVersion() > through {
				useSnapshot = false
				skipPrefetch = true
				continue
			}
			decoded, cases, derr := s.unpack(snap.GetData())
			if derr != nil {
				if !errors.Is(derr, errOtherEvents) {
					slog.WarnContext(ctx, "urdr: ignoring remote snapshot that does not decode", "stream", ref, "err", derr)
				}
				useSnapshot = false
				skipPrefetch = true
				continue
			}
			state, seen = decoded, cases
			version = snap.GetVersion()
			useSnapshot = false
			if keep {
				snapData := slices.Clone(snap.GetData())
				size = int64(len(snapData))
				if cache.fits(key, size) {
					kept = cachedState{base: version, snapshot: snapData}
				} else {
					keep = false
					kept = cachedState{}
				}
			}
		}
		for _, record := range page.GetRecords() {
			if record.GetVersion() != version+1 || record.GetVersion() > through || record.GetStreamId() != id || record.GetStreamType() != s.typ {
				return state, version, seen, cached, connect.NewError(connect.CodeDataLoss, "history gap")
			}
			event, err := s.decode(store.Record{Stream: ref, Version: record.GetVersion(), Case: record.GetEvent().GetEventCase(), Data: record.GetEvent().GetData()})
			if err != nil {
				return state, version, seen, cached, err
			}
			if keep {
				data := record.GetEvent().GetData()
				size += eventSize(data)
				if cache.fits(key, size) {
					// Upcasters may mutate their input. Retain the wire bytes only.
					kept.events = append(kept.events, cachedEvent{data: data})
				} else {
					keep = false
					kept = cachedState{}
				}
			}
			seen = seen.with(s.caseOf(event, record.GetEvent().GetData()))
			state = state.Apply(event)
			version++
		}
		if version == through {
			if keep && version > start {
				if key != ref && s.snapshotEvery > 0 && uint64(len(kept.events)) >= s.snapshotEvery {
					// No commit replaces these events by a snapshot, so that
					// they would grow with the stream.
					if data, err := s.pack(state, seen); err == nil {
						kept = cachedState{base: version, snapshot: data}
					}
				}
				cache.put(key, kept)
			}
			return state, version, seen, cached, nil
		}
		if len(page.GetRecords()) == 0 {
			return state, version, seen, cached, connect.NewError(connect.CodeOutOfRange, "incomplete history")
		}
	}
}

// lineAttempts is how many times more often than others a command is decided that
// has the turns of the rows. It only loses against other processes.
const lineAttempts = 4

func (c *Command[S, C]) executeRemote(ctx context.Context, cmd C, run attempt, expected uint64, meta store.Metadata, traceParent string, staleDecides bool, denial error, observation *commandTrace) (out Result[S], err error) {
	ephemeral := run.key == ""
	defer func() {
		if ephemeral && run.uncertain {
			err = maybeDecided(err)
		}
		err = undecided(err)
	}()
	var zero Result[S]
	if err := c.app.refuseFormer(ctx); err != nil {
		return zero, err
	}
	refs, hash := run.refs, run.hash
	if ephemeral {
		run.key = "generated/" + NewID()
	}
	var input any
	// inLine is set once the command has the turns of the rows that it reads.
	prepared, turned, inLine := false, false, false
	// Another run of this request in the process may decide it while this one
	// waits for its turn. looked is how many had their turn before the last
	// lookup of the outcome.
	var copies *engine.Copies
	var looked uint64
	if len(hash) > 0 {
		copies = c.app.engine.JoinCopies(refs[0], run.key)
		defer copies.Leave()
	}
	propose := len(refs) == 1 && len(hash) > 0 && c.load == nil && c.expected == nil && c.app.cache != nil && ctx.Value(proposalCommand{}) == c
	reads := &rowReads{app: c.app}
	if ctx.Value(rowReadsKey{}) != nil {
		ctx = context.WithValue(ctx, rowReadsKey{}, nil) // The Load of another command sends this one.
	}
	outside := ctx
	// overtaken is set when another command has changed the rows. The next attempt
	// follows at once: it has the turns, or it gets in line for them.
	overtaken := false
	var loaded time.Time
	var passed time.Duration // How long the command let others pass.
	var last error
	for tries, lost := 0, 0; tries < c.app.engine.MaxAttempts; tries++ {
		observation.attempts = tries + lost + 1
		refresh := propose && tries == 1 && connect.CodeOf(last) == connect.CodeAborted
		if tries > 0 && !refresh && !overtaken && !remoteRetry(ctx, tries) {
			return zero, ctx.Err()
		}
		overtaken = false
		foldCtx := ctx
		var prefetched *v1.ReadHistoryResponse
		var prefix uint64
		if propose && tries == 0 {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			foldCtx = context.WithValue(ctx, proposalRef{}, refs[0])
		} else if tries > 0 || len(hash) > 0 {
			if copies != nil {
				looked = copies.Turns()
			}
			out, after, history, err := c.lookupOrHistory(ctx, run, expected)
			if err != nil {
				last = err
				if connect.CodeOf(err) == connect.CodeUnavailable {
					continue
				}
				return zero, err
			}
			if out != nil {
				var empty S
				return c.remoteResult(ctx, run, out, empty, tries, observation)
			}
			prefix, prefetched = after, history
		}
		if !prepared && c.load != nil && denial == nil {
			// Under overload, spare what the input is loaded from too.
			err := c.app.engine.QueueFull(ctx, refs)
			if err != nil {
				return zero, err
			}
			if values := reads.values(); turned && !inLine && len(values) > 0 {
				// Commands get in each other's way. In this process, the ones that
				// decide on the rows now do it one after another.
				give, err := c.app.engine.TakeRowTurns(outside, values)
				if err != nil {
					return zero, err
				}
				defer give()
				inLine = true
			}
			loaded = time.Now()
			input, err = c.load(reads.begin(ctx), cmd)
			if err != nil {
				return zero, err
			}
			prepared = true
		}
		if !turned {
			// The input is loaded and a recorded outcome found outside the
			// turn. Commands on one stream then decide one after another.
			in, give, waited, err := c.app.engine.TakeTurns(ctx, refs)
			observation.waited = waited
			if err != nil {
				return zero, err
			}
			defer func() {
				if copies != nil {
					copies.EndTurn()
				}
				give()
			}()
			turned = true
			ctx = in
			if propose && tries == 0 {
				foldCtx = context.WithValue(ctx, proposalRef{}, refs[0])
			} else {
				foldCtx = ctx
			}
			if copies != nil && copies.Turns() != looked && (!propose || tries > 0) {
				// Another run of this request may have decided it. Look its
				// outcome up again, and the state that it left.
				tries--
				continue
			}
			if waited > 0 {
				// The command before this one changed the stream.
				prefetched = nil
			}
		}
		if prepared && !inLine && c.app.engine.RowsWanted(outside, reads.values()) {
			// Others are in line for the rows. This command would change them before
			// the first one has decided, again and again. Get in line, too.
			prepared = false
			tries--
			continue
		}
		if prefetched != nil {
			foldCtx = context.WithValue(foldCtx, historyPrefix{refs[0], prefix}, prefetched)
		}
		state, versions, seen, cached, err := c.fold(foldCtx, refs, nil)
		observation.cached = cached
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
			CommandId:        run.key,
			Payload:          hash,
			RunId:            meta.RunID,
			CausedBy:         meta.CausedBy,
			CorrelationId:    meta.CorrelationID,
			Actor:            meta.Actor,
			TraceParent:      traceParent,
			EphemeralOutcome: ephemeral,
			Source:           run.id.GetSource(),
			Epoch:            run.id.GetEpoch(),
			Prepared:         run.prepared,
			DecideBefore:     run.decideBefore,
			Firing:           run.firing,
			Effect:           run.effect,
		}.Build()
		var next S
		var events [][]store.NewEvent
		var former []*v1.RowChange
		stale := expected != 0 && versions[0] != expected && denial == nil
		if denial != nil {
			err = denial
		} else if stale {
			if !staleDecides {
				return c.staleResult(ctx, run, tries, observation)
			}
			err = connect.Errorf(connect.CodeFailedPrecondition, "%s is at version %d, not %d", refs[0], versions[0], expected)
		} else if err = c.required(refs, versions); err == nil {
			// What a rejection by version says does not depend on the events.
			err = c.knows(ctx, refs, seen)
		}
		if err == nil {
			former = c.formerRows(refs, versions, state)
			if events, next, err = c.decide(ctx, state, cmd, input); err == nil {
				err = c.storable(events)
			}
		}
		var snaps []store.SnapshotWrite
		if err != nil {
			rej := engine.Rejection(decision.Undecided(err))
			if !engine.IsDecision(rej.Code()) {
				// The proposed state may be stale, even on a retry of a saved command.
				if propose && tries == 0 {
					propose = false
					tries--
					continue
				}
				// The state may be the one that the same request left.
				if res, found, err := c.decidedMeanwhile(ctx, run, tries, observation); found {
					return res, err
				}
				return zero, rej
			}
			data, err := engine.MarshalRejection(rej)
			if err != nil {
				return zero, err
			}
			req.SetRejection(data)
		}
		var pair *v1.CommitAtomicRequest
		view := c.app.emitted.latest.Load()
		if len(refs) == 2 || (len(c.app.uniques)+len(c.app.lists) > 0 && len(events) > 0) || len(reads.all) > 0 {
			if pair, err = c.atomicRequest(ctx, req, refs, versions, seen, events, former, next, reads.all); err != nil {
				return zero, err
			}
		}
		decisions := pair.GetDecisions()
		if pair == nil {
			decisions = []*v1.CommitDecisionRequest{req}
			if len(events) > 0 {
				snaps = c.setRemoteEvents(req, refs, versions, seen, events, next)
			}
		}
		out, err := underContract(ctx, c.app, decisions, func() (*v1.CommitAtomicResponse, error) {
			if !inLine {
				waited, done := c.app.engine.LetRowsPass(outside, changedValues(former, pair.GetRows(), reads.values()), engine.PassTime-observation.waited-passed)
				defer done()
				passed += waited
			}
			if latest := c.app.emitted.latest.Load(); latest != view && len(events) > 0 {
				// The rows depend on the lists that the contract has. The Cell would
				// take one that is left out as unchanged for one that nobody has made.
				rows, err := c.rowChanges(ctx, refs, versions, seen, events, former, next)
				if err != nil {
					return nil, err
				}
				if pair == nil && len(rows) > 0 {
					pair = v1.CommitAtomicRequest_builder{Decisions: decisions}.Build()
				}
				if pair != nil {
					pair.SetRows(rows)
				}
				view = latest
			}
			if err := reads.known(ctx); err != nil {
				return nil, err
			}
			if pair != nil {
				return c.app.cell.CommitAtomic(ctx, pair)
			}
			one, err := c.app.cell.CommitDecision(ctx, req)
			if err == nil {
				c.app.cache.recordRemoteCommit(refs[0], versions[0], req, one, snaps)
			}
			return cellatomic.Single(one), err
		})
		if err != nil {
			last = err
			switch {
			case cellatomic.HasReason(err, cellatomic.EpochEndedReason):
				return c.recovered(ctx, run, observation)
			case emission.IsRefused(err) || cellatomic.HasReason(err, cellatomic.EventUnknownReason):
				return zero, err
			case connect.CodeOf(err) == connect.CodeUnavailable:
				if !emission.IsClosed(err) { // The Cell has refused this one.
					run.uncertain = true
				}
				continue
			case connect.CodeOf(err) == connect.CodeAborted:
				if reads.refused(err) {
					prepared, overtaken = false, true
					if inLine && lost > 0 {
						// Once can be a command of this process that was not in line yet.
						c.app.engine.RowsLost(reads.values(), time.Since(loaded))
					}
					if inLine && lost < lineAttempts*c.app.engine.MaxAttempts {
						// Another command was faster, so that commands do go on.
						lost++
						tries--
					}
				}
				continue
			}
			return zero, c.cellError(err)
		}
		observation.stale = stale
		return c.remoteResult(ctx, run, out, next, tries, observation)
	}
	return zero, last
}

// lookupOrHistory looks up the outcome of a run. On a miss of a command on one
// stream it may return the history after a prefix, to decide on.
func (c *Command[S, C]) lookupOrHistory(ctx context.Context, run attempt, expected uint64) (out *v1.CommitAtomicResponse, prefix uint64, history *v1.ReadHistoryResponse, err error) {
	if len(run.refs) == 2 {
		out, err = c.findOnce(ctx, run)
		return out, 0, nil, c.cellError(err)
	}
	req := c.lookupRequest(run)
	if c.load == nil && expected == 0 {
		prefix = c.app.cache.prefixVersion(run.refs[0])
		req.SetHistoryAfterVersion(prefix)
		if prefix == 0 {
			req.SetSnapshotStateVersion(c.kept[0].snapshotName())
		}
	}
	found, err := c.app.cell.LookupDecision(ctx, req)
	if err != nil && prefix > 0 && connect.CodeOf(err) == connect.CodeInvalidArgument {
		c.app.cache.forget(run.refs[0])
		prefix = 0
		req.SetHistoryAfterVersion(0)
		found, err = c.app.cell.LookupDecision(ctx, req)
	}
	if err == nil {
		err = run.answered(found.HasOutcome(), found.GetUndecidedCommandId())
	}
	if err != nil {
		return nil, 0, nil, c.cellError(err)
	}
	return cellatomic.Single(found.GetOutcome()), prefix, found.GetHistory(), nil
}

// decidedMeanwhile returns the outcome of a copy of the command that was
// decided after this one was looked up, such as in another process.
func (c *Command[S, C]) decidedMeanwhile(ctx context.Context, run attempt, tries int, observation *commandTrace) (res Result[S], found bool, err error) {
	if len(run.hash) == 0 {
		return res, false, nil
	}
	out, err := c.findOnce(ctx, run)
	if err != nil || out == nil {
		return res, false, c.cellError(err)
	}
	var empty S
	res, err = c.remoteResult(ctx, run, out, empty, tries, observation)
	return res, true, err
}

// staleResult handles an expected-version mismatch.
func (c *Command[S, C]) staleResult(ctx context.Context, run attempt, tries int, observation *commandTrace) (Result[S], error) {
	if res, found, err := c.decidedMeanwhile(ctx, run, tries, observation); found || err != nil {
		return res, err
	}
	observation.stale = true
	return Result[S]{}, connect.NewError(connect.CodeAborted, "unexpected stream version")
}

func (c *Command[S, C]) setRemoteEvents(req *v1.CommitDecisionRequest, refs []store.StreamRef, versions []uint64, seen []caseSet, events [][]store.NewEvent, next S) []store.SnapshotWrite {
	var batch []*v1.DecidedEvent
	for _, e := range events[0] {
		batch = append(batch, v1.DecidedEvent_builder{EventCase: e.Case, EventNumber: e.Number, Data: e.Data}.Build())
	}
	req.SetEvents(batch)
	if len(batch) == 0 {
		return nil
	}
	snaps := c.snapshot(refs, versions, seen, events, next)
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
				cache.put(w.Stream, cachedState{base: w.Snapshot.Version, snapshot: slices.Clone(w.Snapshot.Data)})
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

func (c *Command[S, C]) remoteResult(ctx context.Context, run attempt, out *v1.CommitAtomicResponse, next S, tries int, observation *commandTrace) (Result[S], error) {
	if out.HasAdopted() {
		return c.adopted(ctx, run, out, tries, observation)
	}
	var zero Result[S]
	refs, versions := run.refs, out.GetVersions()
	if len(versions) != len(refs) {
		return zero, connect.NewError(connect.CodeDataLoss, "incomplete atomic result")
	}
	observation.replayed = out.GetReplayed()
	observation.version, observation.token = versions[0], out.GetToken()
	if err := run.adopts(out.GetEpoch()); err != nil {
		return zero, err
	}
	if err := c.outcome(run, out); err != nil {
		return zero, err
	}
	if observation.replayed {
		var err error
		if next, err = c.stateAfter(ctx, refs, versions, tries); err != nil {
			return zero, err
		}
	}
	res := result(refs, versions, observation.token, next)
	res.Decision = c.decision(run, out)
	return res, nil
}

// stateAfter returns the state that a decided command left.
func (c *Command[S, C]) stateAfter(ctx context.Context, refs []store.StreamRef, versions []uint64, tries int) (S, error) {
	var zero S
	// A lost response can be recovered while the new owner is still
	// catching up. Retry only the pinned read within the original budget.
	for {
		state, _, _, _, err := c.fold(ctx, refs, versions)
		if err == nil {
			return state, nil
		}
		if connect.CodeOf(err) == connect.CodeOutOfRange {
			// The versions that the outcome names are gone.
			return zero, c.cellError(cellatomic.Deleted())
		}
		tries++
		if connect.CodeOf(err) != connect.CodeUnavailable || tries >= c.app.engine.MaxAttempts {
			return zero, err
		}
		if !remoteRetry(ctx, tries) {
			return zero, ctx.Err()
		}
	}
}

// adopted returns the outcome that an effect has from another request. A
// rejection comes with the Result, too.
func (c *Command[S, C]) adopted(ctx context.Context, run attempt, out *v1.CommitAtomicResponse, tries int, observation *commandTrace) (Result[S], error) {
	a := out.GetAdopted()
	refs, versions := make([]store.StreamRef, len(a.GetStreams())), make([]uint64, len(a.GetStreams()))
	for i, s := range a.GetStreams() {
		refs[i], versions[i] = cellatomic.Ref(s), s.GetVersion()
	}
	if len(refs) == 0 {
		return Result[S]{}, connect.NewError(connect.CodeDataLoss, "incomplete adopted outcome")
	}
	observation.replayed, observation.version, observation.token = true, versions[0], out.GetToken()
	known := slices.EqualFunc(refs, run.refs, func(a, b store.StreamRef) bool { return a.Type == b.Type })
	run.refs = refs
	d := c.proof(run, out.GetEpoch(), versions, len(out.GetRejection()) > 0)
	d.SetOperation(a.GetCommand())
	d.SetInputDigest(nil) // It is not the one of this request.
	var state S
	if len(out.GetRejection()) == 0 && known {
		var err error
		if state, err = c.stateAfter(ctx, refs, versions, tries); err != nil {
			return Result[S]{}, err
		}
	}
	if !known {
		slog.WarnContext(ctx, "urdr: a send got the outcome of a command on streams of other types, which was decided for the effect before", "command", c.name, "decided", a.GetCommand(), "stream", refs[0], "effect", run.key)
	}
	res := result(refs, versions, out.GetToken(), state)
	res.Decision, res.Adopted = d, true
	if len(out.GetRejection()) == 0 {
		return res, nil
	}
	rejection, err := engine.UnmarshalRejection(out.GetRejection())
	if err != nil {
		return Result[S]{}, err
	}
	return res, decision.Recorded(rejection, d)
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

func await(ctx context.Context, c Cell, name, token string) (err error) {
	defer func() { err = undecided(err) }()
	for {
		res, err := c.Passed(ctx, v1.PassedRequest_builder{Subscriber: name, Token: token}.Build())
		if err != nil {
			if connect.CodeOf(err) != connect.CodeUnavailable {
				return err
			}
		} else {
			switch res.GetStatus() {
			case v1.PassedResponse_STATUS_PASSED, v1.PassedResponse_STATUS_NO_WRITES:
				return nil
			case v1.PassedResponse_STATUS_OUT_OF_RANGE:
				return connect.Errorf(connect.CodeOutOfRange, "%q started after events of this command and never gets them", name)
			case v1.PassedResponse_STATUS_WAITING:
			case v1.PassedResponse_STATUS_UNSPECIFIED:
				return connect.NewError(connect.CodeInternal, "the Cell does not say whether the events passed")
			}
		}
		if !remotePause(ctx) {
			return ctx.Err()
		}
	}
}

func (a *App) runUniqueSweep(ctx context.Context) {
	req := v1.SweepUniqueRequest_builder{Poll: true}.Build()
	for ctx.Err() == nil {
		page, err := a.cell.SweepUnique(ctx, req)
		if err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: cleaning unique claims", "err", err)
		}
		if (err != nil || !page.GetProgress()) && !engine.Sleep(ctx, time.Second) {
			return
		}
	}
}

func (a *App) runRemote(ctx context.Context, c *runConfig) {
	var wg sync.WaitGroup
	defer wg.Wait()

	if !a.awaitErased(ctx, slices.DeleteFunc(slices.Clone(a.reactors), func(r *reactor) bool { return !c.runs(r.asFollower()) })) {
		return
	}
	var reactors []*reactor
	for _, r := range a.reactors {
		switch {
		case !c.runs(r.asFollower()):
		case r.bind != nil || r.waits != nil:
			// It also needs the application's database, or a View that does. The
			// others do not wait for that one.
			wg.Go(func() {
				if a.seedForRun(ctx, []*reactor{r}) && (c.has(r) || r.standsBy(r.refusal()) && r.standBy(ctx)) {
					r.startWorkers(ctx, &wg)
					a.recoverActionSteps(ctx, r)
				}
			})
		default:
			reactors = append(reactors, r)
		}
	}
	if !a.seedForRun(ctx, slices.Clone(reactors)) {
		return
	}

	wg.Go(func() { a.record(ctx, c) })
	running := slices.DeleteFunc(slices.Clone(reactors), func(r *reactor) bool { return !c.has(r) })
	wg.Go(func() { a.recoverActionSteps(ctx, running...) })

	if len(a.uniques) > 0 {
		wg.Go(func() { a.runUniqueSweep(ctx) })
	}
	wg.Go(func() { a.keepLists(ctx) })
	if c.runs(Schedules) && len(a.commands) > 0 {
		wg.Go(func() { a.runCellTimers(ctx) })
	}
	for _, r := range reactors {
		if !c.has(r) {
			if c.runs(r.asFollower()) && r.standsBy(r.refusal()) {
				wg.Go(func() {
					if r.standBy(ctx) {
						r.startWorkers(ctx, &wg)
						a.recoverActionSteps(ctx, r)
					}
				})
			}
			continue
		}
		r.startWorkers(ctx, &wg)
	}
	<-ctx.Done()
}

func (r *reactor) startWorkers(ctx context.Context, wg *sync.WaitGroup) {
	for range r.workers {
		wg.Go(func() {
			defer r.retries.Wait()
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
				// Keep lastWarn: some shards can go on while another keeps failing.
				fails = 0
			}
		})
	}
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
			res, err := s.app.cell.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{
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
				record, err := celltail.Decode(rec)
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
		res, err := s.app.cell.ReadStreamPage(ctx, v1.ReadStreamPageRequest_builder{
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
			record, err := celltail.Decode(rec)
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
		captured, err = s.app.cell.CaptureReplay(ctx, v1.CaptureReplayRequest_builder{StreamType: s.typ}.Build())
		if err == nil {
			break
		}
		if connect.CodeOf(err) != connect.CodeUnavailable || attempt >= maxAttempts || !remoteRetry(ctx, attempt) {
			return err
		}
	}
	info := s.app.cell.PositionInfo()
	log, err := logposition.Parse(info)
	if err != nil {
		return err
	}
	ends, err := celltail.Ends(log, captured.GetCuts())
	if err != nil {
		return err
	}
	for _, j := range slices.Sorted(maps.Keys(ends)) {
		after, end := "", ends[j]
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			var res *v1.ReadReplayResponse
			for attempt := 1; ; attempt++ {
				res, err = s.app.cell.ReadReplay(ctx, v1.ReadReplayRequest_builder{
					StreamType:    s.typ,
					Source:        info.GetSource(),
					Shard:         int32(j),
					AfterPosition: after,
					EndPosition:   end,
					Limit:         engine.BatchSize,
				}.Build())
				if err == nil {
					break
				}
				if connect.CodeOf(err) != connect.CodeUnavailable || attempt >= maxAttempts || !remoteRetry(ctx, attempt) {
					return err
				}
			}
			next, err := celltail.Next(log, after, end, res)
			if err != nil {
				return err
			}
			if recs := res.GetRecords(); len(recs) > 0 {
				batch := make([]Delivery[E], 0, len(recs))
				for _, rec := range recs {
					if rec.GetStreamType() != s.typ {
						continue
					}
					record, err := celltail.Decode(rec)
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

func (r *reactor) startGrantRenewal(parent context.Context, grantMu *sync.Mutex, grantID *string, cancelBatch context.CancelFunc, onFatal func(error)) func() {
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
			res, err := r.app.cell.RenewGrant(rpcCtx, v1.RenewGrantRequest_builder{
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

func (r *reactor) pull(ctx context.Context) error {
	if r.destination != nil {
		if wait := r.destination.wait(time.Now()); wait > 0 {
			engine.Sleep(ctx, wait)
			return nil
		}
	}
	c := r.app.cell
	id, _ := r.contractID.Load().(string)
	view, permit, err := r.permitWork(ctx)
	if emission.IsRefused(err) {
		if r.setRefused(err) {
			slog.WarnContext(ctx, "urdr: this process receives no events of a group until the emission contract follows its release", "reactor", r.name, "err", err)
		}
		engine.Sleep(ctx, emissionRetry)
		return nil
	}
	if err != nil {
		return err
	}
	r.setRefused(nil)
	settle, settled := cellstate.Settling(ctx)
	defer settled()
	request := rand.Text()
	delivery, err := c.PullDelivery(settle, v1.PullDeliveryRequest_builder{RequestId: request, Subscriber: r.name, ContractId: id, HandlerVersion: r.version, MaxParked: uint32(r.maxParked), Knows: r.knows.all(), Emission: permit}.Build())
	if emission.IsChanged(err) {
		_, err = r.app.readEmission(ctx, view)
		return err
	}
	if connect.CodeOf(err) == connect.CodeUnavailable {
		// The Cell may have granted events all the same. They would wait for the lease.
		r.retries.Go(ctx, remoteGrantLease, func(ctx context.Context) error {
			_, err := c.ReleaseGrant(ctx, v1.ReleaseGrantRequest_builder{Subscriber: r.name, RequestId: request}.Build())
			return err
		})
	}
	if err != nil {
		return err
	}
	learned := r.knows.add(slices.DeleteFunc(delivery.GetNeeds(), func(event string) bool { return !r.app.canHandle(view.contract, event) }), view.version)
	batch := delivery.GetGrant()
	var records []store.Record
	for _, rec := range batch.GetRecords() {
		record, err := celltail.Decode(rec)
		if err != nil {
			return err
		}
		records = append(records, record)
	}
	r.withdrawErrs(ctx)
	if delivery.GetSuperseded() && r.contract != nil {
		handed, err := r.handedOver(ctx, id)
		if err != nil {
			return err
		}
		if !handed {
			// An operator cleared its lane. Only a new start may choose the
			// position. The caller retries soon, because the other shards go on.
			return connect.Errorf(connect.CodeFailedPrecondition, "group %q is no longer registered in the Cell: restart this process", r.name)
		}
	}
	if delivery.GetSuperseded() {
		if !r.superseded.Swap(true) {
			slog.WarnContext(ctx, "urdr: the group belongs to another release or handler version; this process receives none of its events", "reactor", r.name, "handler_version", r.version)
		}
		// Keep asking: it can return to this one.
		engine.Sleep(ctx, time.Second)
		return nil
	}
	if r.superseded.Swap(false) {
		slog.InfoContext(ctx, "urdr: the group is back at this release and handler version", "reactor", r.name, "handler_version", r.version)
		r.app.recoverActionSteps(ctx, r)
	}
	if batch.GetGrantId() == "" || len(records) == 0 {
		if !learned { // Otherwise the next pull can get what waits.
			remotePause(ctx)
		}
		return nil
	}
	var grantMu sync.Mutex
	grantID := batch.GetGrantId()
	batchCtx, cancelBatch := context.WithCancel(r.app.ownWork().in(ctx))
	defer cancelBatch()
	var fatalErr atomic.Pointer[error]
	stopRenew := r.startGrantRenewal(ctx, &grantMu, &grantID, cancelBatch, func(err error) {
		if err != nil {
			fatalErr.CompareAndSwap(nil, &err)
		}
	})
	defer stopRenew()
	grant := &deliveryGrant{owner: r, cell: r.app.cell, subscriber: r.name, epoch: r.app.cell.Epoch(), id: func() string {
		grantMu.Lock()
		defer grantMu.Unlock()
		return grantID
	}}
	batchCtx = context.WithValue(batchCtx, deliveryGrantKey{}, grant)
	progress, runErr := r.deliverCell(batchCtx, records, delivery, view.version)
	stopRenew()
	cancelBatch()
	if progress.revoked {
		r.app.telemetry.skipped.Add(ctx, 1, metric.WithAttributes(reactorAttrs(r)...))
		return nil
	}
	if f := fatalErr.Load(); f != nil {
		r.setErr(records[0], *f)
		if runErr == nil || errors.Is(runErr, context.Canceled) {
			return *f
		}
	}
	if runErr != nil {
		return runErr
	}
	r.clearErrs(records, progress)
	// A handler can have ended long after the process was told to stop.
	settle, settled = cellstate.Settling(ctx)
	defer settled()
	grantMu.Lock()
	finalGrantID := grantID
	grantMu.Unlock()
	end := func(ctx context.Context) error {
		var err error
		if progress.none {
			_, err = c.ReleaseGrant(ctx, v1.ReleaseGrantRequest_builder{Subscriber: r.name, GrantId: finalGrantID}.Build())
		} else {
			_, err = c.Ack(ctx, r.ack(finalGrantID, progress))
		}
		if err != nil {
			return err
		}
		return r.settled(ctx, grant, records, delivery, progress)
	}
	err = end(settle)
	// Whoever sees an error here finds the failure in the status too.
	for _, f := range progress.errs {
		r.setErr(f.rec, f.err)
	}
	if connect.CodeOf(err) == connect.CodeUnavailable {
		r.retries.Go(ctx, remoteGrantLease, end)
	}
	return err
}

// settled removes what the Cell kept for the retries of events that have passed.
func (r *reactor) settled(ctx context.Context, grant *deliveryGrant, records []store.Record, delivery *v1.PullDeliveryResponse, progress cellProgress) error {
	if progress.skips > 0 {
		r.app.telemetry.skipped.Add(ctx, int64(progress.skips), metric.WithAttributes(reactorAttrs(r)...))
	}
	if r.contract == nil || r.contract.GetView() {
		return nil
	}
	if err := grant.collect(ctx, r); err != nil {
		return err
	}
	for _, i := range delivery.GetSkipped() {
		if err := r.collectSkipped(ctx, records[i].Position); err != nil {
			return err
		}
	}
	return nil
}

// handedOver tells whether an operation gave the group to another release, whose
// contract is not the one with this ID.
func (r *reactor) handedOver(ctx context.Context, id string) (bool, error) {
	out, err := r.app.cell.GetState(ctx, v1.GetStateRequest_builder{Keys: []string{cellstate.ContractKey(r.name)}}.Build())
	if err != nil {
		return false, err
	}
	if len(out.GetEntries()) != 1 {
		return false, connect.NewError(connect.CodeDataLoss, "missing contract entry")
	}
	return cellstate.HandedOver(r.name, id, out.GetEntries()[0])
}

func (r *reactor) ack(grant string, p cellProgress) *v1.AckRequest {
	ack := v1.AckRequest_builder{Subscriber: r.name, GrantId: grant, ThroughPosition: p.through, Park: p.park, Blocked: p.blocked}
	if len(p.park) > 0 || p.blocked != nil {
		ack.MaxBackoffMillis = r.maxBackoff.Milliseconds()
		if r.maxRetries != UnlimitedRetries {
			ack.MaxRetries = new(uint32(r.maxRetries))
		}
	}
	return ack.Build()
}

func (r *reactor) runRemoteBatch(ctx context.Context, records []store.Record) (int, error) {
	var n int
	var err error
	var incomplete string
	if r.relay != nil {
		n, err = r.relay.batch()(ctx, records)
		incomplete = "urdr: remote relay did not publish all records"
	} else {
		err = r.destination.attempt(ctx, func() error {
			var problem error
			n, problem = r.batch(ctx, records)
			return problem
		})
		incomplete = "urdr: remote batch observer did not consume all records"
	}
	if err == nil && n != len(records) {
		return n, errors.New(incomplete)
	}
	return n, err
}

func (r *reactor) pauseRemote(ctx context.Context, paused bool) error {
	_, err := r.app.cell.PauseSubscriber(ctx, v1.PauseSubscriberRequest_builder{Subscriber: r.name, Paused: paused, Actor: ActorFrom(ctx)}.Build())
	return undecided(err)
}
