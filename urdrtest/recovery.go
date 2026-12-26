package urdrtest

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/restore"
	"github.com/mashiro/urdr/recovery"
	"github.com/mashiro/urdr/store"
)

// Reopen returns another Cluster on the same contents, as another process would
// open it. It fails between Isolate and Resume of Recovery. After a restore
// only a Cluster that was opened later works.
func (c *Cluster) Reopen() (*Cluster, error) { return c.ReopenWithRetention(c.keeps) }

// ReopenWithRetention is Reopen for a process with another OutcomeRetention, as
// two releases of an application have during a deployment.
func (c *Cluster) ReopenWithRetention(d time.Duration) (*Cluster, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isolated {
		return nil, cellatomic.Isolated()
	}
	out := c.bind()
	out.keeps = retained(d)
	return out, nil
}

// Backup copies the contents. Each call of restore opens another Cluster with
// that copy, which does not know that it is one: use Recovery before you write
// to it.
func (c *Cluster) Backup() (restore func() *Cluster) {
	backup := c.copy()
	backup.retention = c.keeps
	return func() *Cluster { return backup.copy().bind() }
}

func (d *database) copy() *database {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := &database{
		source: d.source, keys: d.keys, key: d.key, history: d.history, isolated: d.isolated, approval: d.approval,
		now: d.now, lifetime: d.lifetime, shards: d.shards, retention: d.retention,
		logs:    make([][]*v.ClusterRecord, len(d.logs)),
		streams: make(map[store.StreamRef][]*v.ClusterRecord, len(d.streams)),
		deleted: maps.Clone(d.deleted), closed: maps.Clone(d.closed), snaps: maps.Clone(d.snaps), outs: maps.Clone(d.outs),
		proofs: maps.Clone(d.proofs),
		claims: make(map[cellatomic.Key]*claimGroup, len(d.claims)), groups: map[store.StreamRef]map[string]*claimGroup{},
		rows:       maps.Clone(d.rows),
		outdated:   maps.Clone(d.outdated),
		deliveries: d.deliveries.copy(),
		emission:   d.emission, emissionRecords: maps.Clone(d.emissionRecords),
	}
	for j, log := range d.logs {
		out.logs[j] = slices.Clone(log)
	}
	for ref, records := range d.streams {
		out.streams[ref] = slices.Clone(records)
	}
	// The pointer of a group is its identity.
	groups := map[*claimGroup]*claimGroup{}
	group := func(g *claimGroup) *claimGroup {
		if groups[g] == nil {
			groups[g] = &claimGroup{ref: g.ref, values: maps.Clone(g.values)}
		}
		return groups[g]
	}
	for k, g := range d.claims {
		out.claims[k] = group(g)
	}
	named := func(from map[string]*claimGroup) map[string]*claimGroup {
		to := make(map[string]*claimGroup, len(from))
		for ns, g := range from {
			to[ns] = group(g)
		}
		return to
	}
	for ref, g := range d.groups {
		out.groups[ref] = named(g)
	}
	for _, g := range d.stale {
		out.stale = append(out.stale, named(g))
	}
	return out
}

// Recovery isolates, inspects and resumes the contents after a restore.
func (c *Cluster) Recovery(epochs recovery.EpochRegistry) recovery.Storage {
	return memoryRecovery{c.database, epochs}
}

type memoryRecovery struct {
	*database
	epochs recovery.EpochRegistry
}

func (memoryRecovery) Close() error { return nil }

func (d memoryRecovery) Isolate(ctx context.Context, epoch string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fresh, err := restore.Reserve(ctx, d.epochs, epoch)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if begun, err := restore.Begin(d.history, d.isolated, epoch, fresh); begun || err != nil {
		return err
	}
	ends := make([]string, d.shards)
	for j, log := range d.logs {
		if len(log) > 0 {
			ends[j] = d.keys.encode(uint64(len(log)))
		}
	}
	d.history, d.isolated, d.approval = d.history.Restored(epoch, ends), true, nil
	clear(d.grants)
	c := d.bind()
	var subs []restore.Subscriber
	for _, name := range d.subscribers() {
		subs = append(subs, restore.Subscriber{Name: name, HandlerVersion: c.handlerVersion(name)})
		for j := range d.logs {
			k := laneKey{name, j}
			if d.lanes[k] == nil {
				d.lanes[k] = c.newLane(name)
			}
			l := d.lanes[k]
			l.paused, l.active = true, nil
			l.Lane = l.Restart(time.Now())
		}
	}
	_, err = c.applyState(restore.Pause(subs...))
	return err
}

// subscribers returns every name with a lane or a marker.
func (d memoryRecovery) subscribers() []string {
	names := map[string]bool{}
	for k := range d.lanes {
		names[k.subscriber] = true
	}
	for key := range d.state[0] {
		if strings.HasPrefix(key, cellstate.GenerationPrefix) {
			names[cellstate.ControlName(key)] = true
		}
	}
	return slices.Sorted(maps.Keys(names))
}

// Reconcile works through a Cluster of its own, because no other one can open the
// contents.
func (d memoryRecovery) Reconcile(ctx context.Context, ledger recovery.ErasureLedger) error {
	d.mu.Lock()
	_, err := restore.NewReport(d.source, d.history, d.isolated)
	c := d.bind()
	d.mu.Unlock()
	if err != nil {
		return err
	}
	c.recovering = true
	return emission.Reconcile(ctx, emissions{c}, ledger)
}

func (d memoryRecovery) Inspect(ctx context.Context) (*recovery.Report, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.inspect()
}

func (d memoryRecovery) inspect() (*recovery.Report, error) {
	r, err := restore.NewReport(d.source, d.history, d.isolated)
	if err != nil {
		return nil, err
	}
	for _, log := range d.logs {
		r.Events += uint64(len(log))
	}
	r.Subscribers = d.subscribers()
	for _, name := range r.Subscribers {
		if err := cellstate.InspectWork(r, name, d.state[0][cellstate.ContractKey(name)], d.getWork); err != nil && !cellstate.Incompatible(err) {
			p, e := restore.Damage("progress", err)
			if e != nil {
				return nil, e
			}
			r.Problems = append(r.Problems, p)
		}
	}
	if err := emission.Inspect(d.emissionRecord, slices.Repeat([]uint64{d.emission}, d.shards)...); err != nil {
		problem, err := restore.Damage("emission", err)
		if err != nil {
			return nil, err
		}
		r.Problems = append(r.Problems, problem)
	}
	missing, err := emission.InspectErasures(d.emissionRecord, d.history.Current())
	if err != nil {
		problem, err := restore.Damage("emission", err)
		if err != nil {
			return nil, err
		}
		missing = []recovery.Problem{problem}
	}
	r.Problems = append(r.Problems, missing...)
	for _, entries := range d.state {
		n, err := cellstate.CountSchedules(slices.Collect(maps.Values(entries)))
		if err != nil {
			return nil, err
		}
		r.Schedules += n
	}
	if r.TimerLedger, err = cellstate.ReadTimerLedger(d.timerMarks()); err != nil {
		problem, err := restore.Damage("schedules", err)
		if err != nil {
			return nil, err
		}
		r.Problems = append(r.Problems, problem)
	}
	return r, nil
}

func (d memoryRecovery) timerMarks() []*v.StateEntry {
	marks := make([]*v.StateEntry, d.shards)
	for j := range marks {
		marks[j] = d.state[int32(j)][cellstate.TimerLedgerKey]
	}
	return marks
}

func (d memoryRecovery) Timers(ctx context.Context, visit func(recovery.CellTimer) error) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.isolated {
		return restore.NotIsolated()
	}
	for _, entries := range d.state {
		scan := cellstate.TimerScan{Source: d.source, Visit: visit}
		for _, key := range slices.Sorted(maps.Keys(entries)) {
			if !strings.HasPrefix(key, cellstate.TimerPrefix) {
				continue
			}
			if err := scan.Entry(entries[key]); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (d memoryRecovery) Resume(ctx context.Context, a recovery.Approval) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if done, err := restore.Resumed(d.history, d.isolated, d.approval, a); done || err != nil {
		return err
	}
	r, err := d.inspect()
	if err != nil {
		return err
	}
	approval, err := restore.Approve(r, a)
	if err != nil {
		return err
	}
	if err := restore.Activate(ctx, d.epochs, a.Epoch); err != nil {
		return err
	}
	if a.DropTimerLedger {
		for j, mark := range d.timerMarks() {
			change, err := cellstate.DropTimerLedger(mark)
			if err != nil {
				return err
			}
			if change == nil {
				continue
			}
			if _, err := d.bind().applyState(v.ApplyStateRequest_builder{Shard: int32(j), Changes: []*v.StateChange{change}}.Build()); err != nil {
				return err
			}
		}
	}
	d.approval, d.isolated = approval, false
	return nil
}

func (d memoryRecovery) getWork(j int, key string) (*v.StateEntry, error) {
	return d.state[int32(j)][key], nil
}

func (d memoryRecovery) isolatedWork() cellstate.IsolatedWork {
	c := d.bind()
	return cellstate.IsolatedWork{Log: c.log, State: d.getWork, Owner: (&emissionTx{c: c}).Owner, Event: func(pos string) (int, string, error) {
		j, n, err := c.place(pos)
		if err != nil {
			return 0, "", err
		}
		if n == 0 || n > uint64(len(d.logs[j])) {
			return 0, "", store.ErrUnknownPosition
		}
		rec := d.logs[j][n-1]
		if !rec.HasEvent() {
			return j, "", nil
		}
		return j, rec.GetStreamType(), nil
	}}
}

func (d memoryRecovery) CheckWork(ctx context.Context, w recovery.ActionWork) (recovery.WorkGap, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.isolated {
		return "", restore.NotIsolated()
	}
	return d.isolatedWork().CheckWork(w)
}

func (d memoryRecovery) RestorePage(ctx context.Context, page recovery.WorkPage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.isolated {
		return restore.NotIsolated()
	}
	change, err := d.isolatedWork().RepairWork(page)
	if err != nil || change == nil {
		return err
	}
	if change.Sent != nil {
		c := d.bind()
		if decided, err := c.decidedFor(change.Sent); err != nil || decided != nil {
			return cmp.Or(err, cellstate.WorkConflict())
		}
		c.begin(change.Sent)
	}
	j := int32(change.Shard)
	if change.Resolve {
		w := page.Entry()
		l := d.lanes[laneKey{w.Subscriber, change.Shard}]
		if l == nil {
			return cellstate.NoLane(w.Subscriber)
		}
		pending, err := change.ResolvePending(l.Effects, w.Position())
		if err != nil {
			return err
		}
		l.Effects = pending
		delete(d.state[j], cellstate.SendMarker(w.Effect.GetSend()))
	}
	if entry := change.Record; entry != nil {
		if d.state[j] == nil {
			d.state[j] = map[string]*v.StateEntry{}
		}
		d.state[j][entry.GetKey()] = entry
	}
	d.state[0][change.Progress.GetKey()] = change.Progress
	return nil
}
