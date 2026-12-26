package urdr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/internal/engine"
)

// List has one row for each stream of a type, or none for some of them. The
// Cell keeps the rows and changes them in the transaction that stores the
// events, so a list always has the commands that have returned. It needs no
// View, no table and no token to await.
//
// Its rows are found by a value of the row (By) and sorted by one (Ascending,
// Descending). For anything else, such as totals over many streams, a range of
// values or a search for words, use a View and a database of the application.
type List[R proto.Message] struct {
	rows    *listRows
	name    string
	version string
	rules   func() string
	sameAs  []string
	order   order[R]
	indexes []index[R]
}

// Index is a List by a value of its rows (By).
type Index[R proto.Message, V ListValue] struct {
	list  *List[R]
	name  string
	order order[R]
}

// ListValue is a value to find rows by: also an enum, or another type made from
// one of these.
type ListValue interface {
	~string | ~bool | ~int32 | ~int64 | ~uint32 | ~uint64
}

// SortValue is a value to sort rows by. Strings are compared by their bytes.
// Only the first 512 of them count.
type SortValue interface {
	ListValue | *timestamppb.Timestamp
}

type index[R proto.Message] struct {
	name, kind string
	value      func(R) string
	order      order[R]
}

// order is how rows are sorted. Without a value it is by stream ID only.
type order[R proto.Message] struct {
	kind       string
	value      func(R) string
	descending bool
}

// ListOption configures a List or an Index.
type ListOption[R proto.Message] func(*listOptions[R])

type listOptions[R proto.Message] struct {
	version string
	order   *order[R]
	former  *List[R]
	sameAs  []string
}

// WithListVersion names what the rows are. Change it whenever the function of
// NewList, a function of By or of the order, or Apply gives something else for
// the stored events. If you forget it, the list keeps former rows until their
// streams change, and ops.CheckLists and a running App report that.
// An index that is added or removed, a new event of the stream, another version of
// its upcaster or snapshots, and WithSameRowsAsState are a new version by themselves.
func WithListVersion[R proto.Message](version string) ListOption[R] {
	if !cellatomic.ValidName(version) || len(version) > maxListVersion {
		panic(fmt.Sprintf("urdr: WithListVersion requires a version (1-%d UTF-8 bytes)", maxListVersion))
	}
	return func(o *listOptions[R]) { o.version = version }
}

// maxListVersion leaves room for two marks, each with the 16 digits of what
// versionOf adds.
const maxListVersion = maxVersionName - 2*17

// WithFormerList has the commands of this release make the rows of a former
// version of the list, too. Commands that decide on the list (RowsBy) need it
// when a release changes what its rows are while the former one still runs:
//
//	former := urdr.NewList(orders, "open", Order.OpenBefore)
//	urdr.By(former, "customer", (*shopv1.OpenOrder).GetCustomerId)
//	open := urdr.NewList(orders, "open", Order.Open,
//		urdr.WithListVersion[*shopv1.OpenOrder]("2"), urdr.WithFormerList(former))
//
// Register the former list as that release does, with the same version and
// indexes. The new one takes its place, so do not read the former one. Leave it
// out of the release after that.
//
// The former functions get the state of this release. If Apply makes another state
// of the same events, they cannot return the same rows. Release that first, with
// WithSameRowsAsState, and the other rows after it.
//
// While the former release runs, RowsBy finds the rows of the former list. If
// commands now look for something else than the former function of By returns,
// such as an address in lower case, give the index another name.
func WithFormerList[R proto.Message](former *List[R]) ListOption[R] {
	if former == nil {
		panic("urdr: WithFormerList needs the former list")
	}
	return func(o *listOptions[R]) { o.former = former }
}

// WithSameRowsAsState says that this release makes the same rows as one whose
// stream has a former version of the state (SnapshotEvery). Commands that decide
// on the list (RowsBy) need it when a release changes the state or Apply while the
// former one still runs:
//
//	orders.SnapshotEvery(100, "2") // It was "1".
//	open := urdr.NewList(orders, "open", Order.OpenRow, urdr.WithSameRowsAsState[*shopv1.OpenOrder]("1"))
//
// Commands then make the rows of both releases. When rows of stored events are not
// the same, urdr.Run and ops.PrepareLists fail with FailedPrecondition before any
// is replaced. ops.CheckLists and a running App report a difference that only
// later events show.
//
// To change the rows as well, do that in the next release (WithFormerList). Until
// then the state has to keep what the former rows need.
//
// With or without it, the list is another version, which gets its rows again. So
// leave it until the state changes the next time. Name several versions if
// releases with all of them have run in the last 24 hours. A stream that had no
// snapshots needs none: its state has no version. If commands decide on the list,
// the rows are taken to be the same and compared.
func WithSameRowsAsState[R proto.Message](versions ...string) ListOption[R] {
	if len(versions) == 0 {
		panic("urdr: WithSameRowsAsState needs a version of the state")
	}
	for _, version := range versions {
		if !cellatomic.ValidName(version) || len(version) > maxVersionName {
			panic(fmt.Sprintf("urdr: WithSameRowsAsState requires versions of SnapshotEvery (1-%d UTF-8 bytes), not %q", maxVersionName, version))
		}
	}
	versions = slices.Compact(slices.Sorted(slices.Values(versions)))
	return func(o *listOptions[R]) { o.sameAs = versions }
}

// Ascending sorts the rows by a value of theirs, the lowest first. Rows with the
// same value are in the order of their stream IDs.
func Ascending[R proto.Message, V SortValue](value func(R) V) ListOption[R] {
	return sorted(value, false)
}

// Descending sorts the rows by a value of theirs, the highest first, such as the
// newest. Rows with the same value are in the reverse order of their stream IDs.
func Descending[R proto.Message, V SortValue](value func(R) V) ListOption[R] {
	return sorted(value, true)
}

func sorted[R proto.Message, V SortValue](value func(R) V, descending bool) ListOption[R] {
	if value == nil {
		panic("urdr: a list is sorted by a value of its rows, not by nil")
	}
	o := order[R]{kind: kindOf[V](), descending: descending, value: func(row R) string { return truncate(sortable(value(row))) }}
	return func(opts *listOptions[R]) {
		if opts.order != nil {
			panic("urdr: a list has one order: use one Ascending or Descending")
		}
		opts.order = &o
	}
}

// NewList registers a list of a stream type. row returns the row of a stream
// from its state after a command, usually a method of the state such as
// Order.Row, and nil for a stream that is not in the list. It has at most
// 64 KiB. row must return the same for the same state.
//
// The rows are sorted by stream ID, unless Ascending or Descending says
// otherwise. The list is stored under its name, so never change that.
//
// A new list, or another version of one (WithListVersion), gets the rows of the
// stored events while commands go on. urdr.Run waits for them before it serves.
// Elsewhere App.Run makes them, or ops.PrepareLists, and until then a page is
// Unavailable. The rows of the former release stay until none of its processes has
// used them for 24 hours, or until ops.RetireLists.
func NewList[S State[S, E], E, R proto.Message](stream *Stream[S, E], name string, row func(state S, id string) R, opts ...ListOption[R]) *List[R] {
	app := stream.app
	app.register("registering list " + name)
	switch {
	case !cellatomic.ValidNamespace(name):
		panic(fmt.Sprintf("urdr: invalid list name %q", name))
	case row == nil:
		panic(fmt.Sprintf("urdr: the list %q needs a function that returns the row of a stream", name))
	}
	o := optionsOf(opts)
	switch {
	case o.former != nil && o.sameAs != nil:
		panic(fmt.Sprintf("urdr: the list %q cannot have the same rows (WithSameRowsAsState) and other ones than before (WithFormerList): change the state first and the rows in the next release", name))
	case o.former != nil && (app.lists[name] != o.former.rows || o.former.rows.typ != stream.typ):
		panic(fmt.Sprintf("urdr: the former list of %q has another name or stream", name))
	case o.former != nil && o.former.version == o.version:
		panic(fmt.Sprintf("urdr: the list %q needs another version than the former one: pass WithListVersion", name))
	case o.former == nil && app.lists[name] != nil:
		panic(fmt.Sprintf("urdr: list %q is already registered", name))
	}
	descriptorOf[R]() // It panics unless R is a message.
	l := &List[R]{name: name, version: o.version, rules: stream.listRules, sameAs: o.sameAs}
	if o.order != nil {
		l.order = *o.order
	}
	entry := streamList[S]{none: l.none, row: func(state S, id string) (*v.RowChange, error) { return l.change(row(state, id), id) }}
	l.rows = &listRows{app: app, typ: stream.typ, name: name, version: l.versionOf, rules: stream.declared, sameAs: o.sameAs,
		snapshots:  stream.stateVersion,
		kindOf:     l.kindOf,
		mostOfPage: func() int { return cellatomic.MaxClaims / (len(l.indexes) + 1) },
		row: func(ctx context.Context, id string, version uint64, as *v.ListVersion) (*v.RowChange, uint64, error) {
			by := entry.of(as)
			switch version {
			case 0:
				return by.none(), 0, nil
			case latest:
				version = 0
			}
			state, at, seen, err := stream.stateAt(ctx, id, version)
			if connect.CodeOf(err) == connect.CodeNotFound || err == nil && at == 0 {
				return by.none(), 0, nil // It has been deleted.
			}
			if err == nil && as != nil {
				state, err = stream.stateFor(ctx, stream.ref(id), at, seen, nil, as.GetCases(), state)
			}
			if err != nil {
				return nil, 0, err
			}
			change, err := by.row(state, id)
			if err != nil {
				// No command could store this row, and nobody can change the events.
				slog.WarnContext(ctx, "urdr: a stream is not in a list, because its row is invalid", "stream", stream.ref(id), "list", name, "err", err)
				change = by.none()
			}
			return change, at, nil
		}}
	app.lists[name] = l.rows
	entry.rows = l.rows
	if o.former == nil {
		stream.lists = append(stream.lists, entry)
		return l
	}
	l.rows.formers = append([]*listRows{o.former.rows}, o.former.rows.formers...)
	i := slices.IndexFunc(stream.lists, func(f streamList[S]) bool { return f.rows == o.former.rows })
	entry.formers = append([]streamList[S]{stream.lists[i]}, stream.lists[i].formers...)
	stream.lists[i] = entry
	return l
}

// listRules identifies what the state of a stream comes from, as far as urdr
// knows it. A release that does not know a case of the events makes other rows.
func (s *Stream[S, E]) listRules() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%q %q", s.typ, s.snapshotStateVersion())
	fields := s.oneof.Fields()
	var cases []string
	for i := range fields.Len() {
		cases = append(cases, fmt.Sprintf(" %d %q", fields.Get(i).Number(), fields.Get(i).Name()))
	}
	slices.Sort(cases)
	_, _ = fmt.Fprintf(h, "%q %q", s.rules.conversion, cases)
	return hex.EncodeToString(h.Sum(nil))
}

func optionsOf[R proto.Message](opts []ListOption[R]) listOptions[R] {
	var o listOptions[R]
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

// By finds the rows of list by a value of theirs, such as
// (*shopv1.Order).GetEmail. name names the index in the version of the list. The
// value has at most 512 bytes. The rows have the order of the list, unless By
// has another one.
func By[R proto.Message, V ListValue](list *List[R], name string, value func(R) V, opts ...ListOption[R]) *Index[R, V] {
	list.rows.app.register("adding an index to list " + list.name)
	o := optionsOf(opts)
	switch {
	case name == "" || !cellatomic.ValidIndex(name):
		panic(fmt.Sprintf("urdr: invalid index name %q of the list %q", name, list.name))
	case value == nil:
		panic(fmt.Sprintf("urdr: the index %q of the list %q needs a value of the row", name, list.name))
	case slices.ContainsFunc(list.indexes, func(i index[R]) bool { return i.name == name }):
		panic(fmt.Sprintf("urdr: the list %q already has the index %q", list.name, name))
	case len(list.indexes)+1 == cellatomic.MaxIndexes:
		panic(fmt.Sprintf("urdr: the list %q has more than %d indexes", list.name, cellatomic.MaxIndexes-1))
	case o.version != "" || o.former != nil || o.sameAs != nil:
		panic(fmt.Sprintf("urdr: the index %q has no version of its own: pass WithListVersion, WithFormerList and WithSameRowsAsState to NewList", name))
	}
	sort := list.order
	if o.order != nil {
		sort = *o.order
	}
	list.indexes = append(list.indexes, index[R]{name: name, kind: kindOf[V](), order: sort, value: func(row R) string { return sortable(value(row)) }})
	return &Index[R, V]{list: list, name: name, order: sort}
}

// Page reads a page of the whole list, in its order, with the page token and the
// page size of a request as Paginate takes them. The page has all commands that
// have returned. It can have fewer rows than asked for when they are large, and
// has then a next one. A page has at most 1000 rows.
//
// A row that a command moves to another place between two pages can be on both
// or on none of them. All others are on one.
func (l *List[R]) Page(ctx context.Context, token string, size int32, opts ...PageOption) (Page[R], error) {
	return l.page(ctx, "", "", l.order.descending, token, size, opts)
}

// Page reads a page of the rows with this value, as List.Page does.
func (i *Index[R, V]) Page(ctx context.Context, value V, token string, size int32, opts ...PageOption) (Page[R], error) {
	key := sortable(value)
	if !cellatomic.ValidRowValue(key) {
		// No row can have it.
		return Page[R]{}, connect.Errorf(connect.CodeInvalidArgument, "invalid value of %q: it has at most 512 bytes of UTF-8 without NUL", i.name)
	}
	return i.list.page(ctx, i.name, key, i.order.descending, token, size, opts)
}

// place is the last row of a page, in the token of the next one.
type place struct{ Sort, ID string }

func (l *List[R]) page(ctx context.Context, index, value string, descending bool, token string, size int32, opts []PageOption) (Page[R], error) {
	after, limit, err := pageAfter[place](token, size, opts)
	if err != nil {
		return Page[R]{}, err
	}
	req := v.ListRowsRequest_builder{List: l.name, Version: l.versionOf(), Index: index, Value: value,
		Descending: descending, Limit: min(limit, cellatomic.MaxRowPage)}.Build()
	if after != nil {
		if after.ID == "" {
			return Page[R]{}, connect.NewError(connect.CodeInvalidArgument, "invalid page token")
		}
		req.SetAfter(v.RowPlace_builder{Sort: after.Sort, StreamId: after.ID}.Build())
	}
	var rows []*v.ListedRow
	var next *v.RowPlace
	for {
		out, made, err := l.rows.read(ctx, req)
		if err != nil {
			return Page[R]{}, undecided(l.rows.refused(err))
		}
		if rows, next = overlay(req, out, made); len(rows) > 0 || next == nil {
			break
		}
		req.SetAfter(next)
	}
	items, err := l.decode(rows)
	if err != nil {
		return Page[R]{}, err
	}
	page := Page[R]{Items: items}
	if next != nil {
		if page.Next, err = encodeToken(place{next.GetSort(), next.GetStreamId()}); err != nil {
			return Page[R]{}, engine.Failure(err)
		}
	}
	return page, nil
}

// versionOf returns the version of the rows. It has what changes them as far as
// urdr can tell: first the shape of a row, and then what the state of the stream
// comes from. The application names the rest (WithListVersion).
func (l *List[R]) versionOf() string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%q %q", descriptorOf[R]().FullName(), l.order.kind)
	indexes := map[string]index[R]{}
	for _, i := range l.indexes {
		indexes[i.name] = i
	}
	for _, name := range slices.Sorted(maps.Keys(indexes)) {
		_, _ = fmt.Fprintf(h, " %q %q %q", name, indexes[name].kind, indexes[name].order.kind)
	}
	rules := sha256.Sum256(fmt.Appendf(nil, "%s %q", l.rules(), l.sameAs))
	return l.version + "#" + hex.EncodeToString(h.Sum(nil)[:8]) + "#" + hex.EncodeToString(rules[:8])
}

func (l *List[R]) kindOf(name string) string {
	i := slices.IndexFunc(l.indexes, func(i index[R]) bool { return i.name == name })
	if i < 0 {
		return ""
	}
	return l.indexes[i].kind
}

// none is the change that takes a stream out of the list.
func (l *List[R]) none() *v.RowChange {
	c := v.RowChange_builder{List: l.name, Version: l.versionOf(), Indexes: []string{""}}.Build()
	for _, i := range l.indexes {
		c.SetIndexes(append(c.GetIndexes(), i.name))
	}
	return c
}

// change returns the row of a stream for the Cell.
func (l *List[R]) change(row R, id string) (*v.RowChange, error) {
	c := l.none()
	if any(row) == nil || !row.ProtoReflect().IsValid() {
		return c, nil
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(row)
	if err != nil {
		return nil, engine.Failure(fmt.Errorf("the row of %q in the list %q: %w", id, l.name, err))
	}
	c.SetData(data)
	keys := []*v.RowKey{v.RowKey_builder{Sort: l.order.of(row)}.Build()}
	for _, i := range l.indexes {
		keys = append(keys, v.RowKey_builder{Index: i.name, Value: i.value(row), Sort: i.order.of(row)}.Build())
	}
	for _, k := range keys {
		if !cellatomic.ValidRowValue(k.GetValue()) || !cellatomic.ValidRowValue(k.GetSort()) {
			return nil, connect.Errorf(connect.CodeInvalidArgument,
				"the row of %q cannot be in the index %q of the list %q: a value has at most 512 bytes of UTF-8 without NUL", id, k.GetIndex(), l.name)
		}
	}
	c.SetKeys(keys)
	return c, cellatomic.CheckRow(c)
}

func (o order[R]) of(row R) string {
	if o.value == nil {
		return ""
	}
	return o.value(row)
}

// sortable writes a value so that the bytes have its order.
func sortable[V SortValue](value V) string {
	if t, ok := any(value).(*timestamppb.Timestamp); ok {
		if t == nil {
			return ""
		}
		return signed(t.GetSeconds()) + signed(int64(t.GetNanos()))[8:]
	}
	r := reflect.ValueOf(value)
	switch {
	case r.Kind() == reflect.String:
		return r.String()
	case r.Kind() == reflect.Bool:
		return strconv.FormatBool(r.Bool())
	case r.CanUint():
		return fmt.Sprintf("%016x", r.Uint())
	}
	return signed(r.Int())
}

func signed(n int64) string { return fmt.Sprintf("%016x", uint64(n)^1<<63) }

// kindOf names how sortable writes a type.
func kindOf[V SortValue]() string {
	t := reflect.TypeFor[V]()
	if t.Kind() == reflect.Pointer {
		return "time"
	}
	return strings.TrimSuffix(strings.TrimSuffix(t.Kind().String(), "32"), "64")
}

// truncate cuts a value to sort by before a character that does not fit.
func truncate(s string) string {
	const most = 512
	if len(s) <= most {
		return s
	}
	n := most
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
