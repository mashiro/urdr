package foundationdb

import (
	"context"
	"encoding/binary"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/logposition"
)

// identity is what a domain is beside its layout. No client may learn the key,
// which signs the command tokens.
type identity struct {
	epoch string
	key   []byte
	// state is domainOpen, or how far a restore is.
	state string
	// previous is the epoch that the latest restore ended.
	previous string
}

const (
	domainOpen = "open"
	// domainFenced has the new epoch, but not yet the end of the previous one.
	domainFenced   = "fenced"
	domainIsolated = "isolated"
)

func identityKey(domain string) fdb.Key { return tuple.Tuple{"dense", "identity", domain}.Pack() }

func (i identity) pack() []byte { return tuple.Tuple{i.epoch, i.key, i.state, i.previous}.Pack() }

func decodeIdentity(raw []byte) (identity, error) {
	fields, err := tuple.Unpack(raw)
	if err != nil || len(fields) != 4 {
		return identity{}, gap()
	}
	var i identity
	var ok [4]bool
	i.epoch, ok[0] = fields[0].(string)
	i.key, ok[1] = fields[1].([]byte)
	i.state, ok[2] = fields[2].(string)
	i.previous, ok[3] = fields[3].(string)
	if ok != [4]bool{true, true, true, true} || i.epoch == "" || len(i.key) < 16 {
		return identity{}, gap()
	}
	return i, nil
}

// historyKey holds a past epoch with its ends, numbered from the first.
func historyKey(domain string, parts ...tuple.TupleElement) fdb.Key {
	return append(tuple.Tuple{"dense", "history", domain}, parts...).Pack()
}

// readHistory returns the epochs of a domain, with the current one last.
func readHistory(tx fdb.ReadTransaction, domain, current string) (logposition.History, error) {
	var h logposition.History
	for i, row := range tx.GetRange(tupleChildren(historyKey(domain)), fdb.RangeOptions{}).GetSliceOrPanic() {
		past := new(v.PastEpoch)
		if string(row.Key) != string(historyKey(domain, i)) || proto.Unmarshal(row.Value, past) != nil {
			return nil, gap()
		}
		e := logposition.Epoch{ID: past.GetEpoch(), Ends: make([]string, len(past.GetEnds()))}
		for j, end := range past.GetEnds() {
			e.Ends[j] = string(end)
		}
		h = append(h, e)
	}
	return append(h, logposition.Epoch{ID: current}), nil
}

// auditState is the state of the log audit in one epoch. Every write reads it.
type auditState struct {
	epoch string
	// until is when the audit expires, in Unix nanoseconds, or one of the
	// constants below.
	until int64
}

const (
	auditPending int64 = 0
	auditHalted  int64 = -1
)

func (a auditState) pack() []byte { return tuple.Tuple{a.epoch, a.until}.Pack() }

func decodeAudit(raw []byte) (auditState, error) {
	fields, err := tuple.Unpack(raw)
	if err != nil || len(fields) != 2 {
		return auditState{}, gap()
	}
	epoch, named := fields[0].(string)
	until, ok := fields[1].(int64)
	if !named || !ok || epoch == "" || until < auditHalted {
		return auditState{}, gap()
	}
	return auditState{epoch, until}, nil
}

// auditIn refuses the state of another epoch. This process then knows an
// outdated history and must neither write nor answer a query.
func (g *gateway) auditIn(raw []byte) (auditState, error) {
	a, err := decodeAudit(raw)
	if err == nil && a.epoch != g.log.Epoch() {
		return a, cellatomic.Restored()
	}
	return a, err
}

// fenceKey changes only when a restore starts another epoch. The audit's own
// key changes with every renewal, which must not conflict with the writes.
func (g *gateway) fenceKey() fdb.Key { return tuple.Tuple{"dense", "fence", g.domain}.Pack() }

// guard makes tx conflict with a restore that starts later than its read
// version. The caller also checks the epoch at that version.
func (g *gateway) guard(tx fdb.Transaction) {
	if err := tx.AddReadConflictKey(g.fenceKey()); err != nil {
		panic(err)
	}
}

// writable starts the check of every commit of events: tx belongs to the current
// epoch, and the audit has not halted the domain.
func (g *gateway) writable(tx fdb.Transaction) (check func() error) {
	g.guard(tx)
	raw := tx.Snapshot().Get(g.auditKey())
	return func() error {
		a, err := g.auditIn(raw.MustGet())
		if err == nil && a.until == auditHalted {
			return errAuditHalted
		}
		return err
	}
}

// mutate runs a write in the current epoch, also in a halted domain. The check
// runs beside the reads of fn, and its refusal wins over what fn found.
func mutate[T any](ctx context.Context, g *gateway, fn func(fdb.Transaction) (*T, error)) (*T, error) {
	return run(ctx, g.db.Transact, func(tx fdb.Transaction) (*T, error) {
		g.guard(tx)
		raw := tx.Snapshot().Get(g.auditKey())
		out, err := fn(tx)
		if _, stale := g.auditIn(raw.MustGet()); stale != nil {
			return nil, stale
		}
		return out, err
	})
}

// read runs a query in the current epoch. The check costs no round trip of its
// own and has the read version of fn. Its refusal wins over what fn found: a
// process from before a restore can find anything, or nothing.
func read[T any](ctx context.Context, g *gateway, fn func(fdb.ReadTransaction) (*T, error)) (*T, error) {
	return run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*T, error) {
		raw := tx.Get(g.auditKey())
		out, err := fn(tx)
		if _, stale := g.auditIn(raw.MustGet()); stale != nil {
			return nil, stale
		}
		return out, err
	})
}

// checkEpoch compares the epoch stored with an event to the place of the event,
// and removes it from the record. The position tells it to clients.
func (g *gateway) checkEpoch(j int, stamp []byte, rec *v.ClusterRecord) error {
	epoch := rec.GetStoredEpoch()
	rec.SetStoredEpoch("")
	want, ok := g.log.EpochAt(localStamp(j, stamp))
	if ok && epoch == want {
		return nil
	}
	if epoch != "" && !g.log.History().Has(epoch) {
		if g.inspecting {
			// Nothing commits in an isolated domain, so no newer epoch did it.
			return damage("shard %d has an event of the unknown epoch %q", j, epoch)
		}
		return cellatomic.Restored()
	}
	return gap()
}

func localStamp(j int, stamp []byte) string { return "v1" + string([]byte{byte(j)}) + string(stamp) }

// lastStamp returns the stamp of the last log row of a shard, or nil.
func (g *gateway) lastStamp(j int, rows fdb.RangeResult) ([]byte, error) {
	found, prefix := rows.GetSliceOrPanic(), g.key(j, "log")
	if len(found) == 0 {
		return nil, nil
	}
	if key := found[0].Key; len(key) == len(prefix)+13 && key[len(prefix)] == logStampTag {
		return key[len(prefix)+1:], nil
	}
	return nil, gap()
}

func (g *gateway) lastRow(tx fdb.ReadTransaction, j int) fdb.RangeResult {
	return tx.GetRange(tupleRange(g.key(j, "log")), fdb.RangeOptions{Limit: 1, Reverse: true})
}

func tupleRange(prefix fdb.Key) fdb.KeyRange {
	rng, err := fdb.PrefixRange(prefix)
	if err != nil {
		panic(err)
	}
	return rng
}

// checkEnds confirms that new events get positions after every event and after
// the end of every earlier epoch. A cluster assigns stamps from its own version,
// which can be behind the one of the backup, and then behind says what to do.
func (g *gateway) checkEnds(ctx context.Context) (behind string, err error) {
	why, err := run(ctx, g.db.ReadTransact, func(tx fdb.ReadTransaction) (*string, error) {
		now := tx.GetReadVersion()
		rows := make([]fdb.RangeResult, g.shards)
		for j := range rows {
			rows[j] = g.lastRow(tx, j)
		}
		var why string
		var newest uint64
		for j, r := range rows {
			stamp, err := g.lastStamp(j, r)
			if err != nil {
				return nil, err
			}
			local := ""
			if stamp != nil {
				local = localStamp(j, stamp)
				newest = max(newest, binary.BigEndian.Uint64(stamp))
			}
			if g.log.EndsAfter(j, local) {
				return nil, damage("shard %d has lost events that an earlier epoch had: restore the whole domain", j)
			}
		}
		if version := uint64(now.MustGet()); version < newest {
			why = behindVersion(version, newest)
		}
		return &why, nil
	})
	if err != nil {
		return "", err
	}
	return *why, nil
}

// behindVersion explains a cluster that would assign new events stamps from
// before the last one of the backup.
func behindVersion(version, newest uint64) string {
	return fmt.Sprintf("the cluster is at version %d, before the log at %d: run \"writemode on; advanceversion %d\" in fdbcli", version, newest, newest+1)
}
