package urdr

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
	"github.com/mashiro/urdr/store"
)

// RowsBy loads all rows that index has under a value of the command, for it to
// decide on: the open orders of a customer, or who takes a course. The decision
// commits only if they are still the rows then. If a command has changed one
// since, they are loaded and the command is decided again. That holds for a
// rejection, too. Commands under other values do not matter.
//
// The rows have the order of the index, and the row of the command's own stream
// is one of them. There can be at most 1000 with 1 MiB in all. Beyond that the
// command fails with ResourceExhausted and is not decided. Keep a number in the
// state of a stream instead when so many count (NewCommand2).
//
// Call RowsBy when you wire the command. It returns a Load for NewCommandWith and
// for LoadBoth, or to call in a Load of your own. It loads only for a command:
// elsewhere it is an error, because nothing would check the rows.
func RowsBy[C, R proto.Message, V ListValue](index *Index[R, V], value func(C) V) Load[C, []R] {
	if index == nil || value == nil {
		panic("urdr: RowsBy needs an index and the value of the command to find rows by")
	}
	l := index.list
	l.rows.app.register(fmt.Sprintf("deciding on the index %q of the list %q", index.name, l.name))
	l.rows.decides = true
	return func(ctx context.Context, cmd C) ([]R, error) {
		reads, _ := ctx.Value(rowReadsKey{}).(*rowReads)
		if reads == nil || reads.app != l.rows.app {
			return nil, connect.Errorf(connect.CodeFailedPrecondition, "urdr: RowsBy of the list %q was called outside the Load of a command of its App: read a page instead", l.name)
		}
		key := sortable(value(cmd))
		if !cellatomic.ValidRowValue(key) {
			return nil, connect.Errorf(connect.CodeInvalidArgument, "invalid value of %q: it has at most 512 bytes of UTF-8 without NUL", index.name)
		}
		found, err := l.rows.decideOn(ctx, reads, index.name, key, index.order.descending)
		if err != nil {
			return nil, l.rows.refused(err)
		}
		rows, err := l.decode(found)
		if err != nil {
			return nil, err
		}
		// A former version can have had another order.
		type entry struct {
			sort, id string
			row      R
		}
		entries := make([]entry, len(rows))
		for i, row := range rows {
			entries[i] = entry{id: found[i].GetStreamId(), row: row}
			if index.order.value != nil {
				entries[i].sort = index.order.value(row)
			}
		}
		slices.SortFunc(entries, func(a, b entry) int {
			by := cmp.Or(cmp.Compare(a.sort, b.sort), cmp.Compare(a.id, b.id))
			if index.order.descending {
				return -by
			}
			return by
		})
		for i, e := range entries {
			rows[i] = e.row
		}
		return rows, nil
	}
}

// Loaded is what LoadBoth has loaded.
type Loaded[A, B any] struct {
	A A
	B B
}

// LoadBoth loads a and then b, such as the rows under two values (RowsBy). For
// more than two, or for names of your own, call them in a Load that returns your
// own type.
func LoadBoth[C proto.Message, A, B any](a Load[C, A], b Load[C, B]) Load[C, Loaded[A, B]] {
	if a == nil || b == nil {
		panic("urdr: LoadBoth needs two functions")
	}
	return func(ctx context.Context, cmd C) (in Loaded[A, B], err error) {
		if in.A, err = a(ctx, cmd); err != nil {
			return in, err
		}
		in.B, err = b(ctx, cmd)
		return in, err
	}
}

type rowReadsKey struct{}

// rowReads collects the rows that the input of one command comes from.
type rowReads struct {
	app *App
	mu  sync.Mutex
	// all has the reads of the last Load.
	all []*v.RowsRead
	// avoided are the versions of lists whose rows were outdated when the
	// command was to commit.
	avoided map[string]bool
}

func (r *rowReads) begin(ctx context.Context) context.Context {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.all = nil
	return context.WithValue(ctx, rowReadsKey{}, r)
}

func (r *rowReads) add(read *v.RowsRead) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if slices.ContainsFunc(r.all, func(o *v.RowsRead) bool { return proto.Equal(o, read) }) {
		return nil
	}
	if len(r.all) == cellatomic.MaxReads {
		return connect.Errorf(connect.CodeResourceExhausted, "a command can decide on the rows under at most %d values", cellatomic.MaxReads)
	}
	r.all = append(r.all, read)
	return nil
}

// refused tells whether another Load can make the command commit.
func (r *rowReads) refused(err error) bool {
	outdated := cellatomic.HasReason(err, cellatomic.RowsOutdatedReason)
	if outdated {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, read := range r.all {
			if r.avoided == nil {
				r.avoided = map[string]bool{}
			}
			r.avoided[read.GetList()+"\x00"+read.GetVersion()] = true
		}
	}
	return outdated || cellatomic.HasReason(err, cellatomic.RowsChangedReason)
}

func (r *rowReads) avoids(list, version string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.avoided[list+"\x00"+version]
}

// values names what the commands of this process take turns on once they have
// got in each other's way.
func (r *rowReads) values() []store.StreamRef {
	var refs []store.StreamRef
	for _, read := range r.all {
		if ref := valueRef(read.GetList(), read.GetIndex(), read.GetValue()); !slices.Contains(refs, ref) {
			refs = append(refs, ref)
		}
	}
	return refs
}

// valueRef names a value of an index. No stream type has a NUL.
func valueRef(list, index, value string) store.StreamRef {
	return store.StreamRef{Type: "\x00rows\x00" + list + "\x00" + index, ID: value}
}

// changedValues names the values whose rows a command changes, without the ones
// that it has decided on. The rows of other versions of a list, which follow the
// one of this release, change with it.
func changedValues(former, rows []*v.RowChange, decided []store.StreamRef) []store.StreamRef {
	find := func(all []*v.RowChange, row *v.RowChange) *v.RowChange {
		i := slices.IndexFunc(all, func(o *v.RowChange) bool {
			return o != nil && o.GetList() == row.GetList() && o.GetStreamIndex() == row.GetStreamIndex()
		})
		if i < 0 {
			return nil
		}
		return all[i]
	}
	var refs []store.StreamRef
	for _, now := range rows {
		before := find(former, now)
		if find(rows, now) != now || cellatomic.SameRow(before, now) {
			continue
		}
		for _, k := range slices.Concat(before.GetKeys(), now.GetKeys()) {
			if ref := valueRef(now.GetList(), k.GetIndex(), k.GetValue()); !slices.Contains(refs, ref) && !slices.Contains(decided, ref) {
				refs = append(refs, ref)
			}
		}
	}
	return refs
}

// decideOn reads the rows under a value. It takes the oldest version of the list
// that this release makes the rows of and that has none outdated. While a former
// release runs, that is the former version, of which both releases make the rows.
// Commands of the former release would go on leaving rows of this one outdated.
// Once an event is stored that the former release does not know and that matters,
// the rows of that one are no ground for a decision any more.
// When all versions have outdated rows, it makes the ones of this release, and
// then those of the former versions as well: which version the other running
// releases make is not known here. It does not store rows for a release with
// another state, because they could not be compared any more.
func (l *listRows) decideOn(ctx context.Context, reads *rowReads, index, value string, descending bool) ([]*v.ListedRow, error) {
	if err := l.known(ctx); err != nil {
		return nil, err
	}
	view, err := l.app.emissionNow(ctx)
	if err != nil {
		return nil, err
	}
	request := func(as *v.ListVersion) *v.ListRowsRequest {
		return v.ListRowsRequest_builder{List: l.name, Version: l.versionIn(as), Index: index, Value: value, Descending: descending, Limit: cellatomic.MaxRowPage}.Build()
	}
	type outdated struct {
		as  *v.ListVersion
		out *v.ListRowsResponse
	}
	for repairs := 0; ; {
		var stale []outdated
		var missing error
		for _, as := range l.toDecideOn(view.contract, reads, index) {
			out, err := underContract(ctx, l.app, nil, func() (*v.ListRowsResponse, error) { return l.app.cell.ListRows(ctx, request(as)) })
			switch {
			case emission.IsRefused(err) || connect.CodeOf(err) == connect.CodeUnavailable:
				if as == nil {
					missing = err
				}
			case err != nil:
				return nil, err
			case len(out.GetOutdated()) > 0:
				stale = append(stale, outdated{as, out})
			case out.GetMore():
				return nil, connect.Errorf(connect.CodeResourceExhausted, "the list %q has too many rows under one value to decide on: at most %d with %d bytes", l.name, cellatomic.MaxRowPage, cellatomic.MaxRowBytes)
			default:
				return out.GetRows(), reads.add(v.RowsRead_builder{List: l.name, Version: l.versionIn(as), Index: index, Value: value, Digest: cellatomic.RowsDigest(out.GetRows())}.Build())
			}
		}
		if repairs == 0 {
			// Another release can have come since the last read, with a version that
			// both make.
			before := view.version
			if view, err = l.app.readEmission(ctx, view); err != nil {
				return nil, err
			}
			if view.version != before {
				continue
			}
		}
		if len(stale) == 0 {
			return nil, missing
		}
		if repairs == l.app.engine.MaxAttempts {
			return nil, connect.Errorf(connect.CodeUnavailable, "commands of another release leave rows of the list %q outdated: see how to change a list that commands decide on", l.name)
		}
		if repairs > 0 && !remoteRetry(ctx, repairs) {
			return nil, context.Cause(ctx)
		}
		repairs++
		var failed error // That of this release says the most.
		repaired := false
		ownFirst := repairs == 1 && slices.ContainsFunc(stale, func(s outdated) bool { return s.as == nil })
		for _, s := range stale {
			if s.as != nil && (ownFirst || emission.Claims(l.declared(), s.as)) {
				continue
			}
			rows, err := l.rowsOf(ctx, s.out.GetOutdated(), s.as)
			var wrong error
			if err == nil {
				_, wrong, err = l.eachOutdated(ctx, request(s.as), s.as, s.out, rows)
			}
			err = cmp.Or(err, wrong)
			repaired = repaired || err == nil
			if err != nil && (failed == nil || s.as == nil) {
				failed = err
			}
		}
		if !repaired && failed != nil {
			return nil, failed
		}
	}
}

// toDecideOn returns the versions of the list to look for rows in, with nil for
// the one of this release. Those that were outdated when the command was to
// commit come last.
func (l *listRows) toDecideOn(contract *v.EmissionContract, reads *rowReads, index string) []*v.ListVersion {
	versions := append(l.otherVersions(contract, true), nil)
	versions = slices.DeleteFunc(versions, func(as *v.ListVersion) bool {
		return as != nil && (!l.finds(as.GetVersion(), index) || len(emission.Unseen(contract, l.typ, as.GetCases())) > 0)
	})
	avoided := func(as *v.ListVersion) int {
		if reads.avoids(l.name, l.versionIn(as)) {
			return 1
		}
		return 0
	}
	slices.SortStableFunc(versions, func(a, b *v.ListVersion) int { return cmp.Compare(avoided(a), avoided(b)) })
	return versions
}

// declared is the list as this release makes it.
func (l *listRows) declared() *v.ListVersion {
	rules := l.rules()
	d := v.ListVersion_builder{StreamType: l.typ, List: l.name, Version: l.version(), Conversion: rules.GetConversion(), Snapshots: l.snapshots(), Decides: l.decides, SameRowsAs: l.sameAs}.Build()
	for _, c := range rules.GetCases() {
		d.SetCases(append(d.GetCases(), c.GetNumber()))
	}
	for _, f := range l.formers {
		d.SetFormers(append(d.GetFormers(), emission.ListShape(f.version())))
	}
	slices.Sort(d.GetFormers())
	return d
}

// others returns the other versions of the list in the contract.
func (l *listRows) others(contract *v.EmissionContract) (own *v.ListVersion, others []*v.ListVersion) {
	own = l.declared()
	for _, o := range contract.GetLists() {
		if o.GetStreamType() == l.typ && o.GetList() == l.name && o.GetVersion() != own.GetVersion() {
			others = append(others, o)
		}
	}
	return own, others
}

// otherVersions returns the versions of the list in the contract, except the one
// of this release, that it makes the rows of as well, the oldest first. When only
// the application says that the rows are the same, they first have to be compared,
// which is done once the own version is ready.
func (l *listRows) otherVersions(contract *v.EmissionContract, ready bool) []*v.ListVersion {
	own, found := l.others(contract)
	compared := l.stored(contract).GetReady()
	found = slices.DeleteFunc(found, func(o *v.ListVersion) bool {
		return ready && !o.GetReady() || !emission.Makes(own, o) || emission.Claims(own, o) && (!compared || !l.claims(contract, own, o))
	})
	slices.SortFunc(found, func(a, b *v.ListVersion) int { return cmp.Compare(a.GetNumber(), b.GetNumber()) })
	return found
}

// stored returns the own version as the contract has it, or nil.
func (l *listRows) stored(contract *v.EmissionContract) *v.ListVersion {
	version := l.version()
	for _, o := range contract.GetLists() {
		if o.GetStreamType() == l.typ && o.GetList() == l.name && o.GetVersion() == version {
			return o
		}
	}
	return nil
}

// claims tells whether this release makes the rows of a version that has another
// state. The application says so, or commands decide on the list and one of the
// states has no name. Then it is the release that came later.
func (l *listRows) claims(contract *v.EmissionContract, own, o *v.ListVersion) bool {
	return emission.Claims(own, o) &&
		(slices.Contains(own.GetSameRowsAs(), o.GetSnapshots()) || own.GetDecides() && l.stored(contract).GetNumber() > o.GetNumber())
}

// claimed returns the versions with the rows of another state that this release
// makes, once they are there. They have to be compared.
func (l *listRows) claimed(contract *v.EmissionContract) []*v.ListVersion {
	own, found := l.others(contract)
	return slices.DeleteFunc(found, func(o *v.ListVersion) bool { return !o.GetReady() || !l.claims(contract, own, o) })
}

// finds tells whether a version has the rows under the values of an index of
// this one.
func (l *listRows) finds(version, index string) bool {
	for _, f := range append([]*listRows{l}, l.formers...) {
		if emission.ListShape(f.version()) == emission.ListShape(version) {
			return f.kindOf(index) == l.kindOf(index)
		}
	}
	return false
}

// unmade returns an error when a release that has run lately cannot run beside
// this one (emission.Apart).
func (l *listRows) unmade(contract *v.EmissionContract) error {
	var problems []error
	own := l.declared()
	for _, o := range emission.Apart(contract, own) {
		name, _, _ := strings.Cut(o.GetVersion(), "#")
		functions := emission.HasFunctions(own, o) || emission.HasFunctions(o, own)
		if functions && emission.SameState(own, o) {
			problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "commands decide on the list %q, and this release lacks an event of another one that has used the list in the last 24 hours: "+
				"keep that event until the other release has stopped, or call ops.RetireLists of this release after that", l.name))
			continue
		}
		if functions {
			problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "commands decide on the list %q, and another release that has used it in the last 24 hours has another state (SnapshotEvery) with the version %q of the state; this release has %q: "+
				"give the state another version than that one, and if the rows stay the same, pass urdr.WithSameRowsAsState with the former one to NewList; "+
				"if they change, keep the former values in the state as well, so that the rows stay the same, and change the rows in the next release (urdr.WithFormerList); "+
				"or call ops.RetireLists of this release once that one has stopped", l.name, o.GetSnapshots(), own.GetSnapshots()))
			continue
		}
		problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "commands decide on the list %q, and this release does not make the rows of its version %q, which another release has used in the last 24 hours: "+
			"keep the former functions with urdr.WithFormerList, or call ops.RetireLists of this release once that one has stopped", l.name, name))
	}
	return errors.Join(problems...)
}

// refused returns why the Cell does not have the list, if that is because of
// another release.
func (l *listRows) refused(err error) error {
	if view := l.app.emitted.latest.Load(); emission.IsRefused(err) && view != nil && view.unmade != nil {
		return view.unmade
	}
	return err
}

// decode returns the messages of rows.
func (l *List[R]) decode(rows []*v.ListedRow) ([]R, error) {
	out := make([]R, len(rows))
	var none R
	for i, r := range rows {
		out[i] = none.ProtoReflect().New().Interface().(R)
		if err := proto.Unmarshal(r.GetData(), out[i]); err != nil {
			return nil, engine.Failure(fmt.Errorf("the row of %q in the list %q: %w", r.GetStreamId(), l.name, err))
		}
	}
	return out, nil
}
