package foundationdb

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/logposition"
	"github.com/mashiro/urdr/internal/restore"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// recoveryStorage binds a new gateway for each call, because Isolate changes
// the epoch.
type recoveryStorage struct {
	file, domain, source string
	shards               int
	epochs               recovery.EpochRegistry
}

// OpenRecovery opens a restored domain for recovery, with the URL that Open
// takes. It works while Open refuses the domain.
func OpenRecovery(ctx context.Context, raw string, epochs recovery.EpochRegistry) (recovery.Storage, error) {
	u, err := parseURL(raw)
	if err != nil {
		return nil, err
	}
	return OpenDomainRecovery(ctx, u.file, u.domain, u.source, u.shards, epochs)
}

// OpenDomainRecovery is OpenRecovery with the arguments of OpenDomain.
func OpenDomainRecovery(ctx context.Context, clusterFile, domain, source string, shards int, epochs recovery.EpochRegistry) (recovery.Storage, error) {
	r := recoveryStorage{clusterFile, domain, source, shards, epochs}
	if _, _, err := r.bind(ctx); err != nil {
		return nil, fmt.Errorf("foundationdb: recover domain %q: %w", domain, err)
	}
	return r, nil
}

func (recoveryStorage) Close() error { return nil }

// bound is what one call works on.
type bound struct {
	id      identity
	history logposition.History
}

// bind returns a gateway in the current epoch, whatever the state of the domain.
func (r recoveryStorage) bind(ctx context.Context) (*gateway, *bound, error) {
	g, err := newGateway(r.file, r.domain, r.source, r.shards)
	if err != nil {
		return nil, nil, err
	}
	g.inspecting = true
	b, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*bound, error) { return g.identity(tx) })
	if err != nil {
		return nil, nil, err
	}
	g.adopt(b.id, b.history)
	return g, b, g.log.Validate()
}

// identity reads what bind created, and never creates it.
func (g *gateway) identity(tx fdb.ReadTransaction) (*bound, error) {
	layout, owner, config := binding(g.domain, g.source, g.shards)
	a, b, c := tx.Get(layout), tx.Get(owner), tx.Get(identityKey(g.domain))
	if !bytes.Equal(a.MustGet(), config) || string(b.MustGet()) != g.domain {
		return nil, connect.NewError(connect.CodeFailedPrecondition, "the domain does not exist or has another layout")
	}
	id, err := decodeIdentity(c.MustGet())
	if err != nil {
		return nil, err
	}
	history, err := readHistory(tx, g.domain, id.epoch)
	return &bound{id, history}, err
}

// Isolate fences the writers in one transaction. The other steps then read a
// log that stands still, and a repeated call finishes them.
func (r recoveryStorage) Isolate(ctx context.Context, epoch string) error {
	g, _, err := r.bind(ctx)
	if err != nil {
		return err
	}
	fresh, err := restore.Reserve(ctx, r.epochs, epoch)
	if err != nil {
		return err
	}
	done, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*bool, error) { return g.startEpoch(tx, epoch, fresh) })
	if err != nil || *done {
		return err
	}
	if done, err := g.isolating(ctx, epoch, g.endEpoch); done || err != nil {
		return err
	}
	g, _, err = r.bind(ctx)
	if err != nil {
		return err
	}
	if g.log.Epoch() != epoch {
		return cellatomic.Restored()
	}
	names, _, err := g.subscribers(ctx) // Inspect reports the damage.
	if err != nil {
		return err
	}
	for _, name := range names {
		if done, err := g.isolating(ctx, epoch, func(tx fdb.Transaction, _ *bound) error {
			return g.holdSubscriber(tx, name)
		}); done || err != nil {
			return err
		}
	}
	_, err = g.isolating(ctx, epoch, func(tx fdb.Transaction, b *bound) error {
		b.id.state = domainIsolated
		tx.Set(identityKey(g.domain), b.id.pack())
		return nil
	})
	return err
}

// isolating runs a step of the isolation, unless another call has finished it.
// By then an operator can have opened the domain and resumed subscribers, and a
// call that was slow must not stop them again.
func (g *gateway) isolating(ctx context.Context, epoch string, step func(fdb.Transaction, *bound) error) (done bool, err error) {
	out, err := run(ctx, g.db.Transact, func(tx fdb.Transaction) (*bool, error) {
		b, err := g.identity(tx)
		if err != nil {
			return nil, err
		}
		if b.id.state == domainFenced && b.id.epoch == epoch {
			return new(bool), step(tx, b)
		}
		done, err := restore.Begin(b.history, b.id.state != domainOpen, epoch, true)
		if err == nil && !done {
			err = cellatomic.Restored()
		}
		return &done, err
	})
	if err != nil {
		return false, err
	}
	return *out, nil
}

func interrupted(epoch string) error {
	return connect.Errorf(connect.CodeFailedPrecondition, "recovery: isolating the storage in epoch %q was interrupted: repeat it with that epoch", epoch)
}

// startEpoch refuses every process of the previous epoch from its commit on. It
// reports whether an earlier call finished the isolation.
func (g *gateway) startEpoch(tx fdb.Transaction, epoch string, fresh bool) (*bool, error) {
	b, err := g.identity(tx)
	if err != nil {
		return nil, err
	}
	done := b.id.state == domainIsolated && b.id.epoch == epoch
	if b.id.state == domainFenced {
		if b.id.epoch != epoch {
			return nil, interrupted(b.id.epoch)
		}
		return &done, nil
	}
	if begun, err := restore.Begin(b.history, b.id.state != domainOpen, epoch, fresh); begun || err != nil {
		return &done, err
	}
	tx.Set(identityKey(g.domain), identity{epoch: epoch, key: b.id.key, state: domainFenced, previous: b.id.epoch}.pack())
	tx.Set(g.auditKey(), auditState{epoch: epoch}.pack())
	tx.Set(g.fenceKey(), []byte(epoch))
	g.restartControls(tx, epoch)
	// Wake the polls that sleep. They answer without a read until then.
	wake := []byte(rand.Text()[:8])
	tx.Set(g.key(0, "wake", sweepQueue), wake)
	for j := range g.shards {
		tx.Set(g.key(j, "wake", dueWake), wake)
	}
	// The new epoch verifies the whole log before the first delivery.
	tx.ClearRange(tupleChildren(tuple.Tuple{"audit_cut", g.domain, g.source}.Pack()))
	return &done, nil
}

// endEpoch records where the previous epoch ends. No write can move the ends
// after startEpoch.
func (g *gateway) endEpoch(tx fdb.Transaction, b *bound) error {
	past := b.history[:len(b.history)-1]
	if len(past) > 0 && past[len(past)-1].ID == b.id.previous {
		return nil
	}
	rows := make([]fdb.RangeResult, g.shards)
	for j := range rows {
		rows[j] = g.lastRow(tx, j)
	}
	ended := v.PastEpoch_builder{Epoch: b.id.previous, Ends: make([][]byte, g.shards)}
	for j, row := range rows {
		stamp, err := g.lastStamp(j, row)
		if err != nil {
			return err
		}
		ended.Ends[j] = stamp
	}
	raw, err := proto.Marshal(ended.Build())
	if err != nil {
		return err
	}
	tx.Set(historyKey(g.domain, len(past)), raw)
	return nil
}

// eachPage reads a range in pages of their own transactions. The caller knows
// that nothing writes to it.
func (g *gateway) eachPage(ctx context.Context, rng fdb.KeyRange, visit func(fdb.ReadTransaction, []fdb.KeyValue) error) error {
	begin := rng.Begin.FDBKey()
	for {
		page, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*[]fdb.KeyValue, error) {
			rows := tx.GetRange(fdb.KeyRange{Begin: begin, End: rng.End}, fdb.RangeOptions{Limit: auditLanePageSize}).GetSliceOrPanic()
			return &rows, visit(tx, rows)
		})
		if err != nil {
			return err
		}
		if len(*page) < auditLanePageSize {
			return nil
		}
		begin = append(slices.Clone((*page)[len(*page)-1].Key), 0)
	}
}

// subscribers returns the names that have a lane on any shard, a start record, a
// marker or a contract. The others stay when an operator clears the lanes, and a
// marker can then still say that the subscriber runs. A key without a valid name comes
// back as damage beside the names, because no process can run under it.
func (g *gateway) subscribers(ctx context.Context) (names []string, damaged, err error) {
	found := map[string]bool{}
	collect := func(rng fdb.KeyRange, name func(string) string) error {
		return g.eachPage(ctx, rng, func(_ fdb.ReadTransaction, rows []fdb.KeyValue) error {
			for _, row := range rows {
				last := ""
				if fields, err := tuple.Unpack(row.Key); err == nil && len(fields) == 4 {
					last, _ = fields[3].(string)
				}
				if last = name(last); !valid(last) {
					damaged = damage("the key %x names no subscriber", []byte(row.Key))
					continue
				}
				found[last] = true
			}
			return nil
		})
	}
	same := func(name string) string { return name }
	for j := range g.shards {
		if err := collect(tupleChildren(g.key(j, "lane")), same); err != nil {
			return nil, nil, err
		}
	}
	if err := collect(tupleChildren(g.key(0, "started")), same); err != nil {
		return nil, nil, err
	}
	for _, prefix := range []string{cellstate.GenerationPrefix, cellstate.ContractPrefix} {
		if err := collect(statePrefix(g.key(0, "state", prefix)), cellstate.ControlName); err != nil {
			return nil, nil, err
		}
	}
	return slices.Sorted(maps.Keys(found)), damaged, nil
}

// holdSubscriber pauses a subscriber and revokes its grants. A lane that an
// operator cleared stays so, and takes the pause from the marker. Damage must
// not keep the domain between two states, so a marker that nobody can read or
// that is behind the lanes gets replaced. Inspect reports a damaged start record
// or contract.
func (g *gateway) holdSubscriber(tx fdb.Transaction, name string) error {
	lanes := subscriberLanes(g.readLanes(tx, name), nil)
	var reached, version uint64
	for _, l := range lanes {
		reached, version = max(reached, l.Epoch), max(version, l.HandlerVersion)
	}
	generation, marked, err := g.heldMarker(tx, name, reached)
	if err != nil {
		return err
	}
	version = max(version, marked)
	for j := range lanes {
		if l := &lanes[j]; !l.missing {
			l.Active = nil
			g.setControl(l, cellstate.Marker{Paused: true, HandlerVersion: version}, generation+1)
		}
	}
	if _, err := g.applyState(tx, restore.Pause(restore.Subscriber{Name: name, HandlerVersion: version})); err != nil {
		return err
	}
	g.writeLanes(tx, name, lanes)
	return nil
}

// heldMarker returns the generation and the handler version of a marker. It
// writes another one for a damaged row, and for a lost one when the lanes have
// reached a later generation. That goes on after the present time, which no count
// of pauses reaches, and after the lanes in case the clock went back. So a
// failure from before cannot look current.
func (g *gateway) heldMarker(tx fdb.Transaction, name string, reached uint64) (generation, version uint64, err error) {
	key := cellstate.GenerationKey(name)
	e, err := g.stateEntry(tx, 0, key, tx.Get(g.key(0, "state", key)).MustGet())
	if connect.CodeOf(err) == connect.CodeDataLoss || err == nil && e.GetVersion() < reached {
		tx.ClearRange(tupleChildren(g.key(0, "state", []byte(key))))
		change := cellstate.Put(key, cellstate.Marker{Paused: true}, cellstate.Any)
		e = v.StateEntry_builder{Key: key, Version: max(uint64(g.clockNow().UnixMicro()), reached), Value: change.GetValue()}.Build()
		err = g.writeState(tx, 0, key, nil, e)
	}
	if err != nil || e.GetVersion() == 0 {
		return 0, 0, err
	}
	var m cellstate.Marker
	if cellstate.Decode(e, &m) != nil {
		m = cellstate.Marker{}
	}
	return e.GetVersion(), m.HandlerVersion, nil
}

func (r recoveryStorage) Reconcile(ctx context.Context, ledger recovery.ErasureLedger) error {
	g, b, err := r.bind(ctx)
	if err != nil {
		return err
	}
	if b.id.state == domainFenced {
		return interrupted(b.id.epoch)
	}
	if _, err := restore.NewReport(g.source, b.history, b.id.state == domainIsolated); err != nil {
		return err
	}
	return emission.Reconcile(ctx, emissionStore{g}, ledger)
}

func (r recoveryStorage) Inspect(ctx context.Context) (*recovery.Report, error) {
	g, b, err := r.bind(ctx)
	if err != nil {
		return nil, err
	}
	if b.id.state == domainFenced {
		return nil, interrupted(b.id.epoch)
	}
	report, err := restore.NewReport(g.source, b.history, b.id.state == domainIsolated)
	if err != nil {
		return nil, err
	}
	if err := g.inspect(ctx, report); err != nil {
		return nil, err
	}
	// Another operator can have changed the state since the first read.
	_, now, err := r.bind(ctx)
	if err == nil && (now.id.epoch != b.id.epoch || now.id.state != b.id.state) {
		err = connect.NewError(connect.CodeAborted, "recovery: the storage changed during the inspection")
	}
	return report, err
}

func (g *gateway) inspect(ctx context.Context, report *recovery.Report) error {
	// Damage is a finding. Anything else, such as a timeout, is not.
	found := func(check string, err error) error {
		if err == nil || connect.CodeOf(err) != connect.CodeDataLoss {
			return err
		}
		report.Problems = append(report.Problems, recovery.Problem{Check: check, Detail: err.Error()})
		return nil
	}
	behind, err := g.checkEnds(ctx)
	if err := found("log", err); err != nil {
		return err
	}
	if behind != "" {
		report.Problems = append(report.Problems, recovery.Problem{Check: "version", Detail: behind})
	}
	// The audit reads every event, its place in its stream and every lane.
	if err := found("log", g.auditShards(ctx, false)); err != nil {
		return err
	}
	if err := found("shards", g.inspectShards(ctx)); err != nil {
		return err
	}
	if err := found("emission", g.inspectEmission(ctx)); err != nil {
		return err
	}
	if err := (emissionStore{g}).Read(ctx, func(get emission.Get) error {
		missing, err := emission.InspectErasures(get, report.Epoch)
		report.Problems = append(report.Problems, missing...)
		return err
	}); err != nil {
		if err := found("emission", err); err != nil {
			return err
		}
	}
	names, damaged, err := g.subscribers(ctx)
	if err != nil {
		return err
	}
	report.Subscribers = names
	marks, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*[]*v.StateEntry, error) {
		marks, err := g.timerMarks(tx)
		return &marks, err
	})
	if err == nil {
		report.TimerLedger, err = cellstate.ReadTimerLedger(*marks)
	}
	if err := found("schedules", err); err != nil {
		return err
	}
	if err := found("progress", damaged); err != nil {
		return err
	}
	for _, name := range report.Subscribers {
		if err := found("progress", g.inspectSubscriber(ctx, name, report)); err != nil {
			return err
		}
	}
	for j := range g.shards {
		n, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*uint64, error) {
			n, err := g.total(tx.Get(g.key(j, "counter")).MustGet())
			return &n, err
		})
		if err != nil {
			if err := found("log", err); err != nil {
				return err
			}
			continue
		}
		report.Events += *n
		for check, step := range map[string]func() error{
			"streams":   func() error { return g.inspectHeads(ctx, j) },
			"outcomes":  func() error { return g.inspectOutcomes(ctx, j) },
			"progress":  func() error { return g.inspectLanes(ctx, j) },
			"schedules": func() error { return g.countSchedules(ctx, j, &report.Schedules) },
		} {
			if err := found(check, step()); err != nil {
				return err
			}
		}
	}
	slices.SortStableFunc(report.Problems, func(a, b recovery.Problem) int { return strings.Compare(a.Check, b.Check) })
	return nil
}

func damage(format string, args ...any) error {
	return connect.Errorf(connect.CodeDataLoss, format, args...)
}

// inspectShards finds data that no process of this layout reads or audits.
func (g *gateway) inspectShards(ctx context.Context) error {
	all, last := tupleChildren(tuple.Tuple{[]byte(g.domain)}.Pack()), fdb.Key(tuple.Tuple{[]byte(g.domain), g.shards}.Pack())
	first := fdb.Key(tuple.Tuple{[]byte(g.domain), 0}.Pack())
	_, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*struct{}, error) {
		before := tx.GetRange(fdb.KeyRange{Begin: all.Begin, End: first}, fdb.RangeOptions{Limit: 1})
		beyond := tx.GetRange(fdb.KeyRange{Begin: last, End: all.End}, fdb.RangeOptions{Limit: 1})
		if len(before.GetSliceOrPanic())+len(beyond.GetSliceOrPanic()) > 0 {
			return nil, damage("the domain has data beyond its %d shards", g.shards)
		}
		return &struct{}{}, nil
	})
	return err
}

// inspectSubscriber compares the start record, the contract and the lanes. The
// first registration writes them together.
func (g *gateway) inspectSubscriber(ctx context.Context, name string, report *recovery.Report) error {
	_, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*struct{}, error) {
		s, err := g.subscriber(tx, name)
		if err == nil {
			err = cellstate.CheckOwners(name, s.contract, s.owners())
			if err == nil {
				err = cellstate.InspectWork(report, name, s.contract, g.workState(tx))
			}
		}
		if cellstate.Incompatible(err) {
			err = nil // Only a newer program can read the contract.
		}
		if e, ok := errors.AsType[*connect.Error](err); ok && e.Code() == connect.CodeDataLoss {
			err = damage("subscriber %q: %s", name, e.Message())
		}
		return &struct{}{}, err
	})
	return err
}

// inspectHeads finds a stream that names an event the log does not have. The
// audit only looks from the log to the streams.
func (g *gateway) inspectHeads(ctx context.Context, j int) error {
	return g.eachPage(ctx, tupleChildren(g.key(j, "head")), func(tx fdb.ReadTransaction, rows []fdb.KeyValue) error {
		type last struct {
			ref     store.StreamRef
			version uint64
			stamp   []byte
			body    fdb.FutureByteSlice
		}
		var streams []last
		for _, row := range rows {
			fields, err := tuple.Unpack(row.Key)
			if err != nil || len(fields) != 5 {
				return gap()
			}
			typ, _ := fields[3].(string)
			id, _ := fields[4].(string)
			s := last{ref: store.StreamRef{Type: typ, ID: id}}
			if !validStream(s.ref) || g.shard(s.ref) != j {
				return gap()
			}
			raw, _, err := g.splitHead(row.Value)
			if err != nil {
				return err
			}
			if s.version, err = g.headNumber(row.Value); err != nil {
				return err
			}
			if s.version == 0 {
				continue
			}
			s.stamp = raw[:12]
			s.body = tx.Get(g.key(j, "log", decodeStamp(raw)))
			streams = append(streams, s)
		}
		for _, s := range streams {
			rec := new(v.ClusterRecord)
			key := g.key(j, "log", decodeStamp(s.stamp))
			if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: key, Value: s.body.MustGet()}, rec); err != nil || streamRef(rec) != s.ref || rec.GetVersion() != s.version {
				return damage("stream %s/%s has no event at its version %d", s.ref.Type, s.ref.ID, s.version)
			}
		}
		return nil
	})
}

// inspectOutcomes finds an outcome that names an event or a version its streams
// do not have. A deleted stream keeps its place in the log.
func (g *gateway) inspectOutcomes(ctx context.Context, j int) error {
	return g.eachPage(ctx, tupleChildren(g.key(j, "outcome")), func(tx fdb.ReadTransaction, rows []fdb.KeyValue) error {
		type stored struct {
			outcomePart
			head, body fdb.FutureByteSlice
			key        fdb.Key
		}
		streams := make([]stored, 0, len(rows))
		for _, row := range rows {
			fields, err := tuple.Unpack(row.Key)
			if err != nil || len(fields) != 6 {
				return gap()
			}
			typ, _ := fields[3].(string)
			id, _ := fields[4].(string)
			ref := store.StreamRef{Type: typ, ID: id}
			effect := typ == "" && fields[5] == any(id)
			if !validStream(ref) && !effect || g.shard(ref) != j {
				return gap()
			}
			o, err := parseOutcome(row.Value)
			if err != nil {
				return err
			}
			if effect != (o.decided != nil) {
				return gap()
			}
			parts, err := o.parts(ref)
			if err != nil {
				return err
			}
			if !g.log.History().Has(o.epoch) {
				return damage("a command outcome has the unknown epoch %q", o.epoch)
			}
			for _, part := range parts {
				s := stored{outcomePart: part, head: tx.Get(g.streamKey("head", part.ref))}
				if j := g.shard(part.ref); part.wrote {
					if g.log.EpochAt(j, string(part.stamp.Bytes())) != o.epoch {
						return damage("a command outcome of stream %s/%s has epoch %q and an event of another", part.ref.Type, part.ref.ID, o.epoch)
					}
					s.key = g.key(j, "log", part.stamp)
					s.body = tx.Get(s.key)
				}
				streams = append(streams, s)
			}
		}
		for _, s := range streams {
			if s.wrote {
				rec, raw := new(v.ClusterRecord), s.body.MustGet()
				if raw == nil {
					return damage("a command outcome of stream %s/%s names an event that is not in the log", s.ref.Type, s.ref.ID)
				}
				// The audit reports a damaged row. A deleted event has none.
				j := g.shard(s.ref)
				if _, err := g.decodeLogRow(j, g.key(j, "log"), fdb.KeyValue{Key: s.key, Value: raw}, rec); err == nil && rec.HasEvent() && (streamRef(rec) != s.ref || rec.GetVersion() != s.version) {
					return damage("a command outcome of stream %s/%s names another event", s.ref.Type, s.ref.ID)
				}
			}
			head := s.head.MustGet()
			if gone(head) {
				continue
			}
			n, err := g.headNumber(head)
			if err != nil {
				continue // inspectHeads reports it.
			}
			if s.version > n {
				return damage("a command outcome has version %d of stream %s/%s, which is at version %d", s.version, s.ref.Type, s.ref.ID, n)
			}
		}
		return nil
	})
}

func (g *gateway) inspectLanes(ctx context.Context, j int) error {
	return g.eachPage(ctx, tupleChildren(g.key(j, "lane")), func(tx fdb.ReadTransaction, rows []fdb.KeyValue) error {
		tail, err := g.total(tx.Get(g.key(j, "counter")).MustGet())
		if err != nil {
			return err
		}
		for _, row := range rows {
			l, err := readLane(row.Value)
			fields, e := tuple.Unpack(row.Key)
			if e != nil || len(fields) != 4 {
				return gap()
			}
			switch name := fields[3]; {
			case err != nil || l.Halted || !g.soundLane(j, l, tail):
				return damage("shard %d of subscriber %q is damaged: clear its lane and start it again", j, name)
			case !l.Paused || l.Active != nil:
				return damage("shard %d of subscriber %q runs or holds a grant", j, name)
			}
		}
		return nil
	})
}

func (g *gateway) countSchedules(ctx context.Context, j int, total *int) error {
	count := 0
	err := g.eachPage(ctx, statePrefix(g.key(j, "state", cellstate.TimerPrefix)), func(tx fdb.ReadTransaction, rows []fdb.KeyValue) error {
		entries := make([]*v.StateEntry, len(rows))
		for i, row := range rows {
			e, err := g.stateRow(tx, j, row)
			if err != nil {
				return err
			}
			entries[i] = e
		}
		n, err := cellstate.CountSchedules(entries)
		count += n
		return err
	})
	*total += count
	return err
}

// approvalKey holds the approval that opened the domain in an epoch.
func approvalKey(domain, epoch string) fdb.Key {
	return tuple.Tuple{"dense", "approval", domain, epoch}.Pack()
}

func (r recoveryStorage) Resume(ctx context.Context, a recovery.Approval) error {
	g, b, err := r.bind(ctx)
	if err != nil {
		return err
	}
	stored, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*[]byte, error) {
		raw := tx.Get(approvalKey(g.domain, b.id.epoch)).MustGet()
		return &raw, nil
	})
	if err != nil {
		return err
	}
	if done, err := restore.Resumed(b.history, b.id.state != domainOpen, *stored, a); done || err != nil {
		return err
	}
	report, err := r.Inspect(ctx)
	if err != nil {
		return err
	}
	raw, err := restore.Approve(report, a)
	if err != nil {
		return err
	}
	if len(raw) > maxValue {
		return connect.Errorf(connect.CodeInvalidArgument, "recovery: the evidence is longer than %d bytes: name the record that holds it", maxValue)
	}
	if err := restore.Activate(ctx, r.epochs, a.Epoch); err != nil {
		return err
	}
	_, err = mutate(ctx, g, func(tx fdb.Transaction) (*struct{}, error) {
		now, err := g.identity(tx)
		if err != nil {
			return nil, err
		}
		if now.id.state != domainIsolated {
			// The first try of this transaction can have committed.
			if !bytes.Equal(tx.Get(approvalKey(g.domain, now.id.epoch)).MustGet(), raw) {
				return nil, connect.NewError(connect.CodeAborted, "recovery: the storage changed during the inspection")
			}
			return &struct{}{}, nil
		}
		now.id.state = domainOpen
		tx.Set(identityKey(g.domain), now.id.pack())
		tx.Set(approvalKey(g.domain, now.id.epoch), raw)
		if !a.DropTimerLedger {
			return &struct{}{}, nil
		}
		marks, err := g.timerMarks(tx)
		if err != nil {
			return nil, err
		}
		for j, mark := range marks {
			change, err := cellstate.DropTimerLedger(mark)
			if err != nil {
				return nil, err
			}
			if change == nil {
				continue
			}
			if _, err := g.applyState(tx, v.ApplyStateRequest_builder{Shard: int32(j), Changes: []*v.StateChange{change}}.Build()); err != nil {
				return nil, err
			}
		}
		return &struct{}{}, nil
	})
	return err
}

// timerMarks returns the entry of TimerLedgerKey of each shard.
func (g *gateway) timerMarks(tx fdb.ReadTransaction) ([]*v.StateEntry, error) {
	marks := make([]*v.StateEntry, g.shards)
	for j := range marks {
		entries, err := g.readState(tx, j, []string{cellstate.TimerLedgerKey})
		if err != nil {
			return nil, err
		}
		marks[j] = entries[0]
	}
	return marks, nil
}

// Timers reads page by page. Nothing changes a timer while the domain is
// isolated.
func (r recoveryStorage) Timers(ctx context.Context, visit func(recovery.CellTimer) error) error {
	g, b, err := r.bind(ctx)
	if err != nil {
		return err
	}
	if b.id.state != domainIsolated {
		return restore.NotIsolated()
	}
	for j := range g.shards {
		scan := cellstate.TimerScan{Source: g.source, Visit: visit}
		var page []*v.StateEntry
		// eachPage can repeat a page, so a page is visited after the next one began.
		flush := func() error {
			for _, e := range page {
				if err := scan.Entry(e); err != nil {
					return err
				}
			}
			page = nil
			return nil
		}
		err := g.eachPage(ctx, statePrefix(g.key(j, "state", cellstate.TimerPrefix)), func(tx fdb.ReadTransaction, rows []fdb.KeyValue) error {
			entries := make([]*v.StateEntry, len(rows))
			for i, row := range rows {
				if entries[i], err = g.stateRow(tx, j, row); err != nil {
					return err
				}
			}
			if len(page) != 0 && (len(entries) == 0 || entries[0].GetKey() != page[0].GetKey()) {
				if err := flush(); err != nil {
					return err
				}
			}
			page = entries
			return nil
		})
		if err == nil {
			err = flush()
		}
		if err != nil {
			return err
		}
	}
	return nil
}
