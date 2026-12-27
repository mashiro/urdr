package foundationdb

import (
	"bytes"
	"context"
	"slices"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/cellstate"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/store"
)

type emissionService = emission.Service

// control is the small record of a shard that every transaction which writes to
// the shard reads, with a conflict range. A change of the emission contract, an
// audit halt and a restore write it on every shard at once, and so exclude each
// transaction that has not seen them.
type control struct {
	epoch   string
	version uint64
	halted  bool
}

func (g *gateway) controlKey(j int) fdb.Key { return g.key(j, "emission") }

func (c control) pack() []byte { return tuple.Tuple{c.epoch, c.version, c.halted}.Pack() }

func readControl(raw []byte) (control, error) {
	fields, err := tuple.Unpack(raw)
	if err != nil || len(fields) != 3 {
		return control{}, gap()
	}
	var c control
	var ok [3]bool
	var version int64
	c.epoch, ok[0] = fields[0].(string)
	version, ok[1] = fields[1].(int64)
	c.halted, ok[2] = fields[2].(bool)
	if ok != [3]bool{true, true, true} || c.epoch == "" || version < emission.FirstVersion {
		return control{}, gap()
	}
	c.version = uint64(version)
	return c, nil
}

// running tells whether the shard may change, given its control record.
func (g *gateway) running(raw []byte) (control, error) {
	c, err := readControl(raw)
	if err != nil {
		return c, err
	}
	if c.epoch != g.log.Epoch() {
		return c, cellatomic.Restored()
	}
	if c.halted {
		return c, errAuditHalted
	}
	return c, nil
}

// checkRunning is running for a transaction that has other reads to wait for.
// Such a transaction needs no guard.
func (g *gateway) checkRunning(tx fdb.ReadTransaction, j int) func() error {
	raw := tx.Get(g.controlKey(j))
	return func() error {
		_, err := g.running(raw.MustGet())
		return err
	}
}

// contract returns the definition that a control record names. A version never
// changes, so the ones that this process has seen need no read.
func (g *gateway) contract(tx fdb.ReadTransaction, c control) (*emission.Definition, error) {
	return g.known.Version(c.version, g.emissionRecord(tx.Snapshot()))
}

// emissionRecord reads the records of the emission contract, in parts as large
// as a value may be.
func (g *gateway) emissionRecord(tx fdb.ReadTransaction) emission.Get {
	return func(key string) ([]byte, error) {
		rows := tx.GetRange(tupleChildren(g.key(0, "emission-record", key)), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic()
		if len(rows) == 0 {
			return nil, nil
		}
		var value []byte
		for i, row := range rows {
			if !bytes.Equal(row.Key, g.key(0, "emission-record", key, i)) {
				return nil, gap()
			}
			value = append(value, row.Value...)
		}
		return value, nil
	}
}

// emissionStore implements the storage of the emission service.
type emissionStore struct{ g *gateway }

func (e emissionStore) Identity() (source, epoch string) { return e.g.source, e.g.log.Epoch() }

// Read also serves a halted domain, unlike a write.
func (e emissionStore) Read(ctx context.Context, fn func(emission.Get) error) error {
	_, err := read(ctx, e.g, func(tx fdb.ReadTransaction) (*struct{}, error) {
		return new(struct{}), fn(e.g.emissionRecord(tx))
	})
	return err
}

// promptAttempts is how often a transaction tries to leave nothing for later.
const promptAttempts = 3

func (e emissionStore) Update(ctx context.Context, fn func(emission.Tx) error) error {
	attempts := 0
	_, err := run(ctx, e.g.db.Transact, func(tx fdb.Transaction) (*struct{}, error) {
		attempts++
		if err := e.g.checkRunning(tx, 0)(); err != nil {
			return nil, err
		}
		return new(struct{}), fn(&emissionTx{g: e.g, tx: tx, late: attempts > promptAttempts})
	})
	return err
}

// Exclude needs nothing more. A transaction that changes what another one has
// read makes that one start over.
func (e emissionStore) Exclude(ctx context.Context, fn func(emission.Tx) error) error {
	return e.Update(ctx, fn)
}

func (e emissionStore) Sweep(ctx context.Context, ref store.StreamRef) error {
	return e.g.deleteStream(ctx, ref, func(fdb.Transaction) error { return nil })
}

func (e emissionStore) DropClaims(ctx context.Context, namespace string) (bool, error) {
	more := false
	for j := range e.g.shards {
		page, err := run(ctx, e.g.db.Transact, func(tx fdb.Transaction) (*bool, error) {
			if err := e.g.checkRunning(tx, j)(); err != nil {
				return nil, err
			}
			rows := tx.GetRange(tupleChildren(e.g.key(j, "unique", namespace)), fdb.RangeOptions{Limit: widePageSize}).GetSliceOrPanic()
			for _, row := range rows {
				o, err := unpackOwner(row.Value)
				fields, e2 := tuple.Unpack(row.Key)
				if err != nil || e2 != nil || len(fields) != 5 {
					return nil, gap()
				}
				value, _ := fields[4].(string)
				tx.Clear(row.Key)
				tx.Clear(e.g.ownerKey(o, cellatomic.Key{Namespace: namespace, Value: value}))
			}
			return new(len(rows) == widePageSize), nil
		})
		if err != nil {
			return false, err
		}
		more = more || *page
	}
	return more, nil
}

type emissionTx struct {
	// late is set after a few attempts that had a conflict.
	late bool
	g    *gateway
	tx   fdb.Transaction
}

func (t *emissionTx) Get(key string) ([]byte, error) { return t.g.emissionRecord(t.tx)(key) }

func (t *emissionTx) Put(key string, value []byte) error {
	t.tx.ClearRange(tupleChildren(t.g.key(0, "emission-record", key)))
	for i := 0; i == 0 || i*maxValue < len(value); i++ {
		t.tx.Set(t.g.key(0, "emission-record", key, i), value[i*maxValue:min(len(value), (i+1)*maxValue)])
	}
	return nil
}

// Stop has nothing to do: whoever read a control record that this transaction
// changes conflicts with it, and this transaction with what it has read.
func (t *emissionTx) Stop() error { return nil }

func (t *emissionTx) SetVersion(version uint64) error {
	return t.g.eachControl(t.tx, func(c control, err error) (control, error) {
		switch {
		case err != nil:
		case c.halted:
			err = errAuditHalted
		case c.version != version-1:
			err = gap()
		}
		c.version = version
		return c, err
	})
}

// eachControl changes the control records of all shards. Its reads keep a halt
// and a new version from overwriting each other.
func (g *gateway) eachControl(tx fdb.Transaction, change func(control, error) (control, error)) error {
	reads := make([]fdb.FutureByteSlice, g.shards)
	for j := range reads {
		reads[j] = tx.Get(g.controlKey(j))
	}
	for j, f := range reads {
		c, err := change(readControl(f.MustGet()))
		if err != nil {
			return err
		}
		tx.Set(g.controlKey(j), c.pack())
	}
	return nil
}

// restartControls moves the control records of a restored domain to its new
// epoch, which the audit has not halted. A damaged record stays, for Inspect.
func (g *gateway) restartControls(tx fdb.Transaction, epoch string) {
	reads := make([]fdb.FutureByteSlice, g.shards)
	for j := range reads {
		reads[j] = tx.Get(g.controlKey(j))
	}
	for j, f := range reads {
		if c, err := readControl(f.MustGet()); err == nil {
			tx.Set(g.controlKey(j), control{epoch: epoch, version: c.version}.pack())
		}
	}
}

// inspectEmission checks what every write needs of the emission contract.
func (g *gateway) inspectEmission(ctx context.Context) error {
	_, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*struct{}, error) {
		reads := make([]fdb.FutureByteSlice, g.shards)
		for j := range reads {
			reads[j] = tx.Get(g.controlKey(j))
		}
		versions := make([]uint64, g.shards)
		for j, f := range reads {
			c, err := readControl(f.MustGet())
			if err != nil || c.epoch != g.log.Epoch() || c.halted {
				return nil, damage("the emission control record of shard %d is damaged", j)
			}
			versions[j] = c.version
		}
		return new(struct{}), emission.Inspect(g.emissionRecord(tx), versions...)
	})
	return err
}

// Written conflicts with the first event of the stream type. Later ones do not
// change the answer, and must not hold back the transaction.
func (t *emissionTx) Written(typ string) (bool, error) {
	ranges := make([]fdb.RangeResult, t.g.shards)
	for j := range ranges {
		ranges[j] = t.tx.Snapshot().GetRange(tupleChildren(t.g.key(j, "head", typ)), fdb.RangeOptions{})
	}
	for _, r := range ranges {
		for iter := r.Iterator(); iter.Advance(); {
			if n, err := t.g.headNumber(iter.MustGet().Value); err != nil || n > 0 {
				return n > 0, err
			}
		}
	}
	for j := range ranges {
		if err := t.tx.AddReadConflictRange(tupleChildren(t.g.key(j, "head", typ))); err != nil {
			return false, err
		}
	}
	return false, nil
}

func (t *emissionTx) Ends() ([]string, error) {
	ends := make([]string, t.g.shards)
	for j := range ends {
		n, err := t.g.total(t.tx.Snapshot().Get(t.g.key(j, "counter")).MustGet())
		if err != nil {
			return nil, err
		}
		if n == 0 {
			continue
		}
		if ends[j], err = t.g.lastPosition(t.tx.Snapshot(), j); err != nil {
			return nil, err
		}
	}
	return ends, nil
}

func (t *emissionTx) Group(name string) (*v.GroupContract, error) {
	for j := range t.g.shards {
		if _, err := t.g.relyOn(t.tx, j, name); err != nil {
			return nil, err
		}
	}
	s := t.g.subscriberWith(t.tx, t.tx.Snapshot(), name)
	placed := true
	var halted []error
	for j, l := range s.lanes {
		if l.Halted {
			halted = append(halted, laneDamaged(name, j))
		}
		placed = placed && l.placed()
	}
	var g *v.GroupContract
	var err error
	if !s.contractDamaged {
		g, err = cellstate.Group(name, s.contract, s.owners(), placed)
	}
	// Name all that is damaged. An operator who repairs one record has to know
	// whether the others are healthy.
	damaged := s.damaged
	if connect.CodeOf(err) == connect.CodeDataLoss {
		damaged = append(damaged, err)
	}
	if e := joinDamage(append(damaged, halted...)); e != nil {
		return nil, e
	}
	return g, err
}

func laneDamaged(name string, j int) error {
	return connect.Errorf(connect.CodeDataLoss, "the lane of subscriber %q on shard %d is damaged", name, j)
}

func (t *emissionTx) Handled(name string, ends []string) (bool, error) {
	for j, end := range ends {
		if end == "" {
			continue
		}
		last, err := t.g.stamp(j, end)
		if err != nil {
			return false, err
		}
		at, err := t.g.relyOn(t.tx, j, name)
		if err != nil {
			return false, err
		}
		l, reached, err := t.g.reachedLane(at, j, name, last)
		if connect.CodeOf(err) == connect.CodeDataLoss {
			// Group could read the lane, so either of the two can be wrong.
			return false, connect.Errorf(connect.CodeDataLoss, "the lane of subscriber %q on shard %d does not fit the event counter of the shard", name, j)
		}
		if err != nil || !reached || !l.placed() {
			return false, err
		}
		if l.Parked > 0 && t.g.anyParked(at, j, name) {
			return false, nil
		}
	}
	return true, nil
}

func (t *emissionTx) State(shard int, prefix, after string, limit int) ([]*v.StateEntry, error) {
	rng := statePrefix(t.g.key(shard, "state", prefix))
	if after != "" {
		rng.Begin = append(t.g.key(shard, "state", after), 0)
	}
	page, err := t.g.scanPage(t.tx, v.ScanStateRequest_builder{Shard: int32(shard), Limit: uint32(limit)}.Build(), rng)
	return page.GetEntries(), err
}

func (t *emissionTx) Change(shard int, changes ...*v.StateChange) error {
	_, err := t.g.applyState(t.tx, v.ApplyStateRequest_builder{Shard: int32(shard), Changes: changes}.Build())
	return err
}

func (t *emissionTx) Forget(shard int, e *v.StateEntry) error {
	now, err := t.g.readState(t.tx, shard, []string{e.GetKey()})
	if err != nil || now[0].GetVersion() != e.GetVersion() || !bytes.Equal(now[0].GetValue(), e.GetValue()) {
		return err
	}
	return t.Change(shard, cellstate.Delete(e.GetKey(), int64(e.GetVersion())))
}

func (t *emissionTx) Now() (time.Time, error) { return t.g.clockNow(), nil }

func (t *emissionTx) Known(name string) (bool, error) {
	s, err := t.g.subscriber(t.tx, name)
	if err != nil {
		return false, err
	}
	control, err := t.g.readState(t.tx, 0, cellstate.SubscriberKeys(name))
	if err != nil {
		return false, err
	}
	return len(s.owners()) > 0 || slices.ContainsFunc(control, func(e *v.StateEntry) bool { return e.GetVersion() != 0 }), nil
}

// groupLanes reads the lanes of a group that has started. Unlike Group it
// conflicts with every delivery.
func (t *emissionTx) groupLanes(name string) (subscriber, error) {
	s, err := t.g.subscriber(t.tx, name)
	for j, l := range s.lanes {
		if err == nil && (l.Halted || !l.placed()) {
			err = laneDamaged(name, j)
		}
	}
	return s, err
}

func (t *emissionTx) SetLanes(name, contractID string, frozen bool) error {
	s, err := t.groupLanes(name)
	if err != nil {
		return err
	}
	for j := range s.lanes {
		s.lanes[j].ContractID, s.lanes[j].Frozen = contractID, frozen
	}
	marker := cellstate.Marker{Paused: s.lanes[0].Paused, HandlerVersion: s.lanes[0].HandlerVersion}
	if err := t.g.mark(t.tx, name, s.lanes, marker); err != nil {
		return err
	}
	t.g.writeLanes(t.tx, name, s.lanes)
	t.tx.Set(t.g.key(0, "started", name), encode(startRecord{contractID}))
	return nil
}

func (t *emissionTx) Fence(name string) (bool, error) {
	s, err := t.groupLanes(name)
	if err != nil {
		return false, err
	}
	now := t.g.clockNow()
	for j := range s.lanes {
		l := &s.lanes[j]
		if l.Active == nil {
			continue
		}
		if now.Before(l.Active.Expires.Add(skew)) {
			return false, nil
		}
		l.Active, l.changed = nil, true
	}
	t.g.writeLanes(t.tx, name, s.lanes)
	return true, nil
}

func (t *emissionTx) Unresolved(name string) (bool, error) {
	s, err := t.groupLanes(name)
	return slices.ContainsFunc(s.lanes, func(l subscriberLane) bool { return len(l.Effects) > 0 }), err
}

func (t *emissionTx) Fork(from, to, contractID string) error {
	s, err := t.groupLanes(from)
	if err != nil {
		return err
	}
	lanes := make([]subscriberLane, len(s.lanes))
	for j, l := range s.lanes {
		lanes[j] = subscriberLane{missing: true, lane: lane{Generation: 1, Position: l.Position, Checkpoint: l.Checkpoint, Start: l.Start, ContractID: contractID, Frozen: true}}
	}
	if err := t.g.mark(t.tx, to, lanes, cellstate.Marker{Paused: s.lanes[0].Paused}); err != nil {
		return err
	}
	t.g.writeLanes(t.tx, to, lanes)
	t.g.recordStart(t.tx, to, subscriber{}, contractID)
	return nil
}

func (t *emissionTx) Drop(name string) error {
	for j := range t.g.shards {
		t.g.forgetDelivery(t.tx, j, name)
		t.g.setBack(t.tx, j, name)
		t.tx.Clear(t.g.key(j, "lane", name))
	}
	t.tx.Clear(t.g.key(0, "started", name))
	for _, key := range cellstate.SubscriberKeys(name) {
		// The contract can be long.
		t.tx.Clear(t.g.key(0, "state", key))
		t.tx.ClearRange(tupleChildren(t.g.key(0, "state", []byte(key))))
	}
	return nil
}

// Hold conflicts with every transaction that issues a grant, and with nothing
// else of a delivery.
func (t *emissionTx) Hold(names []string) error {
	return t.limit(names, func(int) ([]byte, error) { return tuple.Tuple{0}.Pack(), nil })
}

// Cut reads the count and the end of a shard at one read version. The grants
// were held before, so none is beyond that end. Later events do not hold it back.
func (t *emissionTx) Cut(names []string) ([]string, error) {
	ends, err := t.Ends()
	if err != nil {
		return nil, err
	}
	return ends, t.limit(names, func(j int) ([]byte, error) {
		n, err := t.g.total(t.tx.Snapshot().Get(t.g.key(j, "counter")).MustGet())
		return tuple.Tuple{int64(n)}.Pack(), err
	})
}

func (t *emissionTx) Open(names []string) error {
	return t.limit(names, func(int) ([]byte, error) { return nil, nil })
}

func (t *emissionTx) limit(names []string, at func(shard int) ([]byte, error)) error {
	for j := range t.g.shards {
		value, err := at(j)
		if err != nil {
			return err
		}
		for _, name := range names {
			if value == nil {
				t.tx.Clear(t.g.limitKey(j, name))
			} else {
				t.tx.Set(t.g.limitKey(j, name), value)
			}
		}
	}
	return nil
}

func (t *emissionTx) Owner(id string) (string, error) {
	return t.g.processor(t.tx, id), nil
}

// processor returns the subscriber that has a processing ID, or "".
func (g *gateway) processor(tx fdb.ReadTransaction, id string) string {
	return string(tx.Get(g.key(0, "processor", id)).MustGet())
}

func (t *emissionTx) SetOwner(id, name string) error {
	if name != "" {
		t.g.own(t.tx, id, name)
		return nil
	}
	if owner := t.g.processor(t.tx, id); owner != "" {
		t.tx.Set(t.g.key(0, "former", id, owner), nil)
		t.tx.Clear(t.g.key(0, "processor", id))
	}
	return nil
}

// own gives a processing ID to a subscriber. The key "former" names one that had
// it until a release left its handler out. That release may go, and the handler
// come back to the events that wait.
func (g *gateway) own(tx fdb.Transaction, id, name string) {
	tx.Set(g.key(0, "processor", id), []byte(name))
	tx.Clear(g.key(0, "former", id, name))
}

func (t *emissionTx) Starts(name string) ([]string, error) {
	starts := make([]string, t.g.shards)
	for j, read := range t.g.readLanes(t.tx.Snapshot(), name) {
		if _, err := t.g.relyOn(t.tx, j, name); err != nil {
			return nil, err
		}
		l, err := readLane(read.MustGet())
		if err != nil || l.Halted {
			return nil, laneDamaged(name, j)
		}
		if l.Start != fromFirst {
			starts[j] = l.Start
		}
	}
	return starts, nil
}

func (t *emissionTx) ShardOf(position string) (int, error) {
	j, _, err := t.g.place(position)
	return j, err
}

func (t *emissionTx) ComparePositions(a, b string) (int, bool) { return t.g.log.ComparePositions(a, b) }

// Claim conflicts with the deletion of the stream.
func (t *emissionTx) Claim(r *v.CommitAtomicRequest) error {
	if gone(t.tx.Get(t.g.streamKey("head", cellatomic.Ref(r.GetDecisions()[0]))).MustGet()) {
		return nil
	}
	return t.g.stageClaims(t.tx, r)
}

// Mark does not conflict with commands. Whoever changes a mark also changes a
// record that this transaction has read, or deletes the stream, which stays so.
func (t *emissionTx) Mark(ref store.StreamRef) (emission.Mark, error) {
	m, _ := markOf(t.tx.Snapshot().Get(t.g.streamKey("head", ref)).MustGet())
	return m, nil
}

// markChanged is a key without a value. Whoever changes a mark writes it, and a
// transaction that relies on the mark and not on the events reads it: commands
// change the head all the time.
func (g *gateway) markChanged(ref store.StreamRef) fdb.Key { return g.streamKey("mark", ref) }

// relyOnMark conflicts with a change of the mark and not with commands.
func (g *gateway) relyOnMark(tx fdb.Transaction, ref store.StreamRef) (emission.Mark, error) {
	m, _ := markOf(tx.Snapshot().Get(g.streamKey("head", ref)).MustGet())
	return m, tx.AddReadConflictKey(g.markChanged(ref))
}

func (t *emissionTx) ForgetSends(ref store.StreamRef) (positions []string, err error) {
	for _, row := range t.tx.GetRange(t.g.laneRange(t.g.shard(ref)), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic() {
		l, err := readLane(row.Value)
		if err != nil {
			return nil, err
		}
		rest, gone := l.Effects.Forget(ref)
		if len(gone) == 0 {
			continue
		}
		l.Effects = rest
		t.tx.Set(row.Key, encodeLane(l))
		positions = append(positions, gone...)
	}
	return positions, nil
}

func (t *emissionTx) Shards() int { return t.g.shards }

func (t *emissionTx) SetMark(ref store.StreamRef, m emission.Mark) error {
	if err := t.tx.AddWriteConflictKey(t.g.markChanged(ref)); err != nil {
		return err
	}
	key := t.g.streamKey("head", ref)
	if m == emission.Closed {
		t.tx.AppendIfFits(key, []byte(closedMark))
		return nil
	}
	// No command moves the head of a closed stream.
	_, head := markOf(t.tx.Get(key).MustGet())
	switch {
	case string(head) == deletedHead:
		t.tx.Set(key, head)
	case m == emission.Erased:
		t.tx.Set(key, append(head, erasingMark...))
		t.tx.Set(t.g.erasingKey(ref), nil)
		rows := t.tx.GetRange(tupleChildren(t.g.streamKey("row-of", ref)), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
		return t.g.clearRows(t.tx, ref, rows.GetSliceOrPanic())
	case head == nil:
		t.tx.Clear(key)
	default:
		t.tx.Set(key, head)
	}
	return nil
}

// Followers conflicts with a subscriber that starts meanwhile. It does not with
// the lanes of the started ones, because their workers write them all the time.
func (t *emissionTx) Followers(ref store.StreamRef) ([]string, error) {
	j := t.g.shard(ref)
	prefix := t.g.key(j, "lane")
	// others is what is left of the range in which a subscriber can start.
	others := t.g.laneRange(j)
	var names []string
	for _, row := range t.tx.Snapshot().GetRange(others, fdb.RangeOptions{Mode: fdb.StreamingModeWantAll}).GetSliceOrPanic() {
		fields, err := tuple.Unpack(row.Key[len(prefix):])
		if err != nil || len(fields) != 1 {
			return nil, gap()
		}
		name, ok := fields[0].(string)
		l, err := readLane(row.Value)
		if err != nil || !ok {
			return nil, gap()
		}
		if l.Unstarted {
			continue
		}
		if err := t.tx.AddReadConflictRange(fdb.KeyRange{Begin: others.Begin, End: row.Key}); err != nil {
			return nil, err
		}
		others.Begin = append(row.Key[:len(row.Key):len(row.Key)], 0)
		names = append(names, name)
	}
	return names, t.tx.AddReadConflictRange(others)
}

func (t *emissionTx) Drained(r *v.DeleteStreamRequest) error {
	ref := cellatomic.Ref(r)
	j := t.g.shard(ref)
	raw := t.tx.Get(t.g.streamKey("head", ref))
	lanes := t.tx.Snapshot().GetRange(t.g.laneRange(j), fdb.RangeOptions{Mode: fdb.StreamingModeWantAll})
	head, _, err := t.g.splitHead(raw.MustGet())
	if err != nil {
		return err
	}
	if n, err := t.g.headNumber(raw.MustGet()); err != nil || n == 0 {
		return err
	}
	return t.g.checkSubscribers(t.tx, r, j, decodeStamp(head), lanes)
}

func (t *emissionTx) Unpark(ref store.StreamRef) error {
	names, err := t.Followers(ref)
	for _, name := range names {
		if err := t.g.unpark(t.tx, name, ref); err != nil {
			return err
		}
	}
	return err
}

// admission is what one transaction reads to check decisions against the
// emission contract: the control record of every shard that it writes to.
type admission struct {
	g     *gateway
	reads map[int]fdb.FutureByteSlice
}

func (g *gateway) admit(tx fdb.Transaction, refs ...store.StreamRef) admission {
	a := admission{g, make(map[int]fdb.FutureByteSlice, len(refs))}
	for _, ref := range refs {
		if j := g.shard(ref); a.reads[j] == nil {
			a.reads[j] = tx.Get(g.controlKey(j))
		}
	}
	return a
}

// wait returns the one version of these shards.
func (a admission) wait() (control, error) {
	var out control
	for _, f := range a.reads {
		c, err := a.g.running(f.MustGet())
		if err != nil {
			return c, err
		}
		if out.version != 0 && out != c {
			return c, gap()
		}
		out = c
	}
	return out, nil
}
