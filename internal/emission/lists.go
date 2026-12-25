package emission

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
	"github.com/mashiro/urdr/store"
)

// maxListVersions limits the versions of one list that commands keep up. One
// more replaces the oldest, whose release registers it again if it still runs.
const maxListVersions = 4

// retiredKey is the record of the versions whose rows can be left.
const retiredKey = "retired"

// Outdated is a row that a command has not made. List is where it is stored.
type Outdated struct {
	Stream int
	List   string
}

// errOutdates tells a path that stores only events to use CommitAtomic.
var errOutdates = connect.NewError(connect.CodeInternal, "the command makes rows outdated")

// IsOutdating reports that error.
func IsOutdating(err error) bool { return errors.Is(err, errOutdates) }

func compareLists(a, b *v.ListVersion) int {
	return cmp.Or(cmp.Compare(a.GetStreamType(), b.GetStreamType()), cmp.Compare(a.GetList(), b.GetList()), cmp.Compare(a.GetVersion(), b.GetVersion()))
}

func findList(lists []*v.ListVersion, l *v.ListVersion) *v.ListVersion {
	i, ok := slices.BinarySearchFunc(lists, l, compareLists)
	if !ok {
		return nil
	}
	return lists[i]
}

// byType returns the sorted lists of each stream type, and an ID of them.
func byType(lists []*v.ListVersion) (map[string][]*v.ListVersion, map[string]string) {
	of, ids := map[string][]*v.ListVersion{}, map[string]string{}
	for _, l := range lists {
		of[l.GetStreamType()] = append(of[l.GetStreamType()], l)
	}
	for typ, all := range of {
		h := sha256.New()
		for _, l := range all {
			fmt.Fprintf(h, "%q %q ", l.GetList(), l.GetVersion())
		}
		ids[typ] = hex.EncodeToString(h.Sum(nil)[:16])
	}
	return of, ids
}

// OtherLists returns the stream types of declared whose lists in the active
// contract are not the declared ones.
func OtherLists(active, declared *v.EmissionContract) map[string]bool {
	_, now := byType(active.GetLists())
	_, mine := byType(declared.GetLists())
	other := map[string]bool{}
	for _, t := range declared.GetTypes() {
		if typ := t.GetStreamType(); now[typ] != mine[typ] {
			other[typ] = true
		}
	}
	return other
}

func checkLists(c *v.EmissionContract) error {
	for i, l := range c.GetLists() {
		switch {
		case l.GetNumber() != 0 || l.GetReady() || c.GetListNumber() != 0:
			return invalid("only the Cell numbers the versions of lists")
		case !cellatomic.ValidNamespace(l.GetList()) || !cellatomic.ValidName(l.GetVersion()):
			return invalid("the stream type %q has an invalid list %q", l.GetStreamType(), l.GetList())
		case find(c, l.GetStreamType()) == nil:
			return invalid("the list %q is of the stream type %q, which the contract does not have", l.GetList(), l.GetStreamType())
		case i > 0 && compareLists(c.GetLists()[i-1], l) == 0:
			return invalid("the contract has the list %q twice", l.GetList())
		}
	}
	return nil
}

// knows tells whether the writer makes the rows of the same lists that the
// contract has.
func (d *Definition) knows(r *v.CommitDecisionRequest) bool {
	return r.GetEmission().GetLists() == d.listsID[r.GetStreamType()]
}

func (d *Definition) storedRows(r *v.CommitAtomicRequest) (rows []*v.RowChange, outdated []Outdated) {
	for i, w := range r.GetDecisions() {
		if len(w.GetEvents()) == 0 {
			continue
		}
		for _, l := range d.lists[w.GetStreamType()] {
			n := slices.IndexFunc(r.GetRows(), func(c *v.RowChange) bool {
				return int(c.GetStreamIndex()) == i && c.GetList() == l.GetList() && c.GetVersion() == l.GetVersion()
			})
			switch {
			case n >= 0:
				row := proto.CloneOf(r.GetRows()[n])
				row.SetList(storedList(l))
				rows = append(rows, row)
			case !d.knows(w):
				outdated = append(outdated, Outdated{i, storedList(l)})
			}
		}
	}
	return rows, outdated
}

func storedList(l *v.ListVersion) string {
	return cellatomic.StoredNamespace(l.GetList(), l.GetNumber())
}

// List returns the stream type of a list and where its rows are.
func (d *Definition) List(list, version string) (typ, stored string, err error) {
	for _, l := range d.Contract.GetLists() {
		if l.GetList() != list || l.GetVersion() != version {
			continue
		}
		if !l.GetReady() {
			return "", "", connect.Errorf(connect.CodeUnavailable, "the list %q does not have the rows of all stored events yet", list)
		}
		return l.GetStreamType(), storedList(l), nil
	}
	return "", "", Refused("the emission contract does not have the list %q in the version %q", list, version)
}

// addLists adds the declared lists that the contract does not have. A list of a
// stream type without events is ready.
func addLists(next, declared *v.EmissionContract, has written) error {
	for _, l := range declared.GetLists() {
		same := func(o *v.ListVersion) bool {
			return o.GetStreamType() == l.GetStreamType() && o.GetList() == l.GetList()
		}
		if findList(next.GetLists(), l) != nil || find(next, l.GetStreamType()) == nil {
			continue
		}
		var oldest *v.ListVersion
		versions := 0
		for _, o := range next.GetLists() {
			if same(o) {
				versions++
				if oldest == nil || o.GetNumber() < oldest.GetNumber() {
					oldest = o
				}
			}
		}
		if versions == maxListVersions {
			next.SetLists(slices.DeleteFunc(next.GetLists(), func(o *v.ListVersion) bool { return o == oldest }))
		}
		old, err := has(l.GetStreamType())
		if err != nil {
			return err
		}
		n := proto.CloneOf(l)
		next.SetListNumber(next.GetListNumber() + 1)
		n.SetNumber(next.GetListNumber())
		n.SetReady(!old)
		next.SetLists(append(next.GetLists(), n))
		slices.SortFunc(next.GetLists(), compareLists)
	}
	return nil
}

func listKey(l *v.ListVersion) string { return fmt.Sprint("list/", l.GetNumber()) }

// changeLists installs other lists while the rest of the contract and a running
// operation stay as they are.
func changeLists(tx Tx, change func(next *v.EmissionContract) error) error {
	if err := tx.Stop(); err != nil {
		return err
	}
	state, active, err := current(tx.Get)
	if err != nil {
		return err
	}
	next := proto.CloneOf(active)
	if err := change(next); err != nil || proto.Equal(next, active) {
		return err
	}
	id, err := keep(tx, next)
	if err != nil {
		return err
	}
	if err := retire(tx, active, next); err != nil {
		return err
	}
	state = proto.CloneOf(state)
	state.SetVersion(state.GetVersion() + 1)
	state.SetContractId(id)
	return install(tx, state)
}

// retire records the lists of active that next does not have. Their rows go
// after the change, which nobody has to wait for.
func retire(tx Tx, active, next *v.EmissionContract) error {
	gone := new(v.EmissionContract)
	if _, err := load(tx.Get, retiredKey, gone); err != nil {
		return err
	}
	n := len(gone.GetLists())
	for _, l := range active.GetLists() {
		if findList(next.GetLists(), l) == nil {
			gone.SetLists(append(gone.GetLists(), l))
		}
	}
	if len(gone.GetLists()) == n {
		return nil
	}
	return save(tx, retiredKey, gone)
}

// dropRetired removes the rows of retired lists. Their numbers never come back,
// so it can go on where another call stopped.
func (s *Service) dropRetired(ctx context.Context) error {
	gone := new(v.EmissionContract)
	if err := s.store.Read(ctx, func(get Get) error {
		proto.Reset(gone)
		_, err := load(get, retiredKey, gone)
		return err
	}); err != nil || len(gone.GetLists()) == 0 {
		return err
	}
	for _, l := range gone.GetLists() {
		for more := true; more; {
			var err error
			if more, err = s.store.DropRows(ctx, storedList(l)); err != nil {
				return err
			}
		}
	}
	return s.store.Update(ctx, func(tx Tx) error {
		left := new(v.EmissionContract)
		if _, err := load(tx.Get, retiredKey, left); err != nil {
			return err
		}
		left.SetLists(slices.DeleteFunc(left.GetLists(), func(l *v.ListVersion) bool {
			return slices.ContainsFunc(gone.GetLists(), func(o *v.ListVersion) bool { return o.GetNumber() == l.GetNumber() })
		}))
		return save(tx, retiredKey, left)
	})
}

// StoreRows stores the rows that still are what the events say.
func (s *Service) StoreRows(ctx context.Context, r *v.StoreRowsRequest) (*v.StoreRowsResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	values, copies := 0, 0
	for i, c := range r.GetRows() {
		if !cellatomic.ValidStream(r.GetStreamType(), c.GetStreamId()) || i > 0 && r.GetRows()[i-1].GetStreamId() >= c.GetStreamId() {
			return nil, invalid("rows need stream IDs in their order")
		}
		if err := cellatomic.CheckRow(c.GetRow()); err != nil {
			return nil, err
		}
		values += len(c.GetRow().GetIndexes())
		copies += cellatomic.RowCopies(c.GetRow())
	}
	if values > cellatomic.MaxClaims {
		return nil, cellatomic.ClaimLimit()
	}
	if copies > cellatomic.MaxRowCopies {
		return nil, cellatomic.RowLimit()
	}
	fill := r.GetFill()
	if len(fill.GetNextCursor()) > 4096 || r.HasFill() && !fill.GetDone() && fill.GetNextCursor() == fill.GetCursor() {
		return nil, invalid("rows of stored events need the cursor of the next ones")
	}
	want := v.ListVersion_builder{StreamType: r.GetStreamType(), List: r.GetList(), Version: r.GetVersion()}.Build()
	var out *v.StoreRowsResponse
	// complete says that all rows are there and the contract does not say so.
	var complete bool
	var number uint64
	err := s.store.Update(ctx, func(tx Tx) error {
		complete = false
		_, active, err := current(tx.Get)
		if err != nil {
			return err
		}
		l := findList(active.GetLists(), want)
		if l == nil {
			return Refused("the emission contract does not have the list %q in the version %q", r.GetList(), r.GetVersion())
		}
		// The record has where the next rows start, and at the end that it is done.
		out = new(v.StoreRowsResponse)
		if _, err := load(tx.Get, listKey(l), out); err != nil {
			return err
		}
		complete, number = out.GetReady() && !l.GetReady(), l.GetNumber()
		if r.HasFill() {
			if out.GetReady() || l.GetReady() || out.GetCursor() != fill.GetCursor() {
				out.SetReady(l.GetReady())
				return nil // Another process has stored these.
			}
			out.SetCursor(fill.GetNextCursor())
			out.SetReady(fill.GetDone())
			if err := save(tx, listKey(l), out); err != nil {
				return err
			}
			complete = fill.GetDone()
		}
		out.SetReady(l.GetReady())
		for _, c := range r.GetRows() {
			row := proto.CloneOf(c.GetRow())
			row.SetList(storedList(l))
			if err := tx.StoreRow(store.StreamRef{Type: r.GetStreamType(), ID: c.GetStreamId()}, c.GetVersion(), row, r.HasFill()); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil || !complete {
		return out, err
	}
	err = s.store.Update(ctx, func(tx Tx) error {
		return changeLists(tx, func(next *v.EmissionContract) error {
			if l := findList(next.GetLists(), want); l != nil && l.GetNumber() == number {
				l.SetReady(true)
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	out.SetReady(true)
	// A new version can have replaced an old one. What is left of that only takes
	// space, until the next call.
	_ = s.dropRetired(ctx)
	return out, nil
}

// RetireLists removes the versions that the caller does not have.
func (s *Service) RetireLists(ctx context.Context, r *v.RetireListsRequest) (*v.RetireListsResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	declared, err := Normalize(r.GetDeclared())
	if err != nil {
		return nil, err
	}
	err = s.store.Update(ctx, func(tx Tx) error {
		return changeLists(tx, func(next *v.EmissionContract) error {
			next.SetLists(slices.DeleteFunc(next.GetLists(), func(l *v.ListVersion) bool {
				return find(declared, l.GetStreamType()) != nil && findList(declared.GetLists(), l) == nil
			}))
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	if err := s.dropRetired(ctx); err != nil {
		return nil, err
	}
	return new(v.RetireListsResponse), nil
}
