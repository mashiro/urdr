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
			return nil, err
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
		// No stream type has a NUL.
		ref := store.StreamRef{Type: "\x00rows\x00" + read.GetList() + "\x00" + read.GetIndex(), ID: read.GetValue()}
		if !slices.Contains(refs, ref) {
			refs = append(refs, ref)
		}
	}
	return refs
}

// decideOn reads the rows under a value. It takes the oldest version of the list
// that this release makes the rows of and that has none outdated. While a former
// release runs, that is the former version, of which both releases make the rows.
// Commands of the former release would go on leaving rows of this one outdated.
func (l *listRows) decideOn(ctx context.Context, reads *rowReads, index, value string, descending bool) ([]*v.ListedRow, error) {
	view, err := l.app.emissionNow(ctx)
	if err != nil {
		return nil, err
	}
	own := l.version()
	request := func(version string) *v.ListRowsRequest {
		return v.ListRowsRequest_builder{List: l.name, Version: version, Index: index, Value: value, Descending: descending, Limit: cellatomic.MaxRowPage}.Build()
	}
	read := func(version string) (*v.ListRowsResponse, error) {
		return underContract(ctx, l.app, nil, func() (*v.ListRowsResponse, error) { return l.app.cell.ListRows(ctx, request(version)) })
	}
	accept := func(version string, out *v.ListRowsResponse) ([]*v.ListedRow, error) {
		if out.GetMore() {
			return nil, connect.Errorf(connect.CodeResourceExhausted, "the list %q has too many rows under one value to decide on: at most %d with %d bytes", l.name, cellatomic.MaxRowPage, cellatomic.MaxRowBytes)
		}
		return out.GetRows(), reads.add(v.RowsRead_builder{List: l.name, Version: version, Index: index, Value: value, Digest: cellatomic.RowsDigest(out.GetRows())}.Build())
	}
	versions := []string{own}
	for i, o := range l.otherVersions(view.contract, true) {
		versions = slices.Insert(versions, i, o.GetVersion())
	}
	for _, version := range versions {
		if reads.avoids(l.name, version) || !l.finds(version, index) {
			continue
		}
		out, err := read(version)
		if version != own && (emission.IsRefused(err) || connect.CodeOf(err) == connect.CodeUnavailable) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if len(out.GetOutdated()) == 0 {
			return accept(version, out)
		}
	}
	// Every version has outdated rows. Make the ones of this release. Commands of
	// a release without the list can leave the next ones outdated meanwhile.
	for range l.app.engine.MaxAttempts {
		out, err := read(own)
		if err != nil {
			return nil, err
		}
		if len(out.GetOutdated()) == 0 {
			return accept(own, out)
		}
		rows, err := l.rowsOf(ctx, out.GetOutdated())
		if err == nil {
			err = l.eachOutdated(ctx, request(own), out, rows)
		}
		if err != nil {
			return nil, err
		}
	}
	return nil, connect.Errorf(connect.CodeUnavailable, "commands of another release leave rows of the list %q outdated: see how to change a list that commands decide on", l.name)
}

// listShape is a version without what the state of the stream comes from. Two
// releases with the same one make the same rows of the same state
// (WithListVersion).
func listShape(version string) string { return version[:max(strings.LastIndexByte(version, '#'), 0)] }

// declared is the list as this release makes it.
func (l *listRows) declared() *v.ListVersion {
	rules := l.rules()
	d := v.ListVersion_builder{StreamType: l.typ, List: l.name, Version: l.version(), Conversion: rules.GetConversion(), Snapshots: l.snapshots(), Decides: l.decides}.Build()
	for _, c := range rules.GetCases() {
		d.SetCases(append(d.GetCases(), c.GetNumber()))
	}
	for _, f := range l.formers {
		d.SetFormers(append(d.GetFormers(), listShape(f.version())))
	}
	slices.Sort(d.GetFormers())
	return d
}

// functionsOf tells whether the release of a has the functions that make the
// rows of b.
func functionsOf(a, b *v.ListVersion) bool {
	shape := listShape(b.GetVersion())
	return listShape(a.GetVersion()) == shape || slices.Contains(a.GetFormers(), shape)
}

// makes tells whether commands of the release of a can store exactly the rows
// of b. Everything else would stay wrong when the release of a has gone, or give
// that of b another state than its own. The release of a leaves out the events
// that the one of b does not know (stateFor), which takes all events.
func makes(a, b *v.ListVersion) bool {
	if !functionsOf(a, b) || a.GetConversion() != b.GetConversion() || a.GetSnapshots() != b.GetSnapshots() ||
		slices.ContainsFunc(b.GetCases(), func(c int32) bool { return !slices.Contains(a.GetCases(), c) }) {
		return false
	}
	return len(a.GetCases()) == len(b.GetCases()) || a.GetConversion() == "" && a.GetSnapshots() == ""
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
// of this release, that it makes the rows of as well, the oldest first.
func (l *listRows) otherVersions(contract *v.EmissionContract, ready bool) []*v.ListVersion {
	own, found := l.others(contract)
	found = slices.DeleteFunc(found, func(o *v.ListVersion) bool { return ready && !o.GetReady() || !makes(own, o) })
	slices.SortFunc(found, func(a, b *v.ListVersion) int { return cmp.Compare(a.GetNumber(), b.GetNumber()) })
	return found
}

// finds tells whether a version has the rows under the values of an index of
// this one.
func (l *listRows) finds(version, index string) bool {
	for _, f := range append([]*listRows{l}, l.formers...) {
		if listShape(f.version()) == listShape(version) {
			return f.kindOf(index) == l.kindOf(index)
		}
	}
	return false
}

// unmade returns an error when commands of this release and of another one that
// has run lately decide on the list and neither has the functions of both. The
// two would refuse the decisions of each other again and again. With different
// upcasters only one of them can store events.
func (l *listRows) unmade(contract *v.EmissionContract) error {
	if !l.decides {
		return nil
	}
	var problems []error
	own, others := l.others(contract)
	for _, o := range others {
		if !o.GetDecides() || own.GetConversion() != o.GetConversion() || functionsOf(own, o) || functionsOf(o, own) {
			continue
		}
		name, _, _ := strings.Cut(o.GetVersion(), "#")
		problems = append(problems, connect.Errorf(connect.CodeFailedPrecondition, "commands decide on the list %q, and this release does not make the rows of its version %q, which another release has used in the last 24 hours: "+
			"keep the former functions with urdr.WithFormerList, or call ops.RetireLists once that release has stopped", l.name, name))
	}
	return errors.Join(problems...)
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
