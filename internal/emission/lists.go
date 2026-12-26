package emission

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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
			_, _ = fmt.Fprintf(h, "%q %q ", l.GetList(), l.GetVersion())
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

// Rows returns the rows of decisions with where they are stored, without the
// lists that the contract does not have, and the rows that become outdated.
func (d *Definition) Rows(decisions []*v.CommitDecisionRequest, changes []*v.RowChange) (rows []*v.RowChange, outdated []Outdated) {
	for i, w := range decisions {
		if len(w.GetEvents()) == 0 {
			continue
		}
		for _, l := range d.lists[w.GetStreamType()] {
			n := slices.IndexFunc(changes, func(c *v.RowChange) bool {
				return int(c.GetStreamIndex()) == i && c.GetList() == l.GetList() && c.GetVersion() == l.GetVersion()
			})
			switch {
			case n >= 0:
				row := proto.CloneOf(changes[n])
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

// Reads returns what a command was decided on with where the rows are stored. A
// version that does not have all rows is no ground for a decision.
func (d *Definition) Reads(r *v.CommitAtomicRequest) ([]*v.RowsRead, error) {
	reads := make([]*v.RowsRead, len(r.GetReads()))
	for i, read := range r.GetReads() {
		_, stored, err := d.List(read.GetList(), read.GetVersion())
		if err != nil {
			return nil, cellatomic.RowsOutdated()
		}
		reads[i] = proto.CloneOf(read)
		reads[i].SetList(stored)
	}
	return reads, nil
}

// ListShape is a version without what the state of the stream comes from. Two
// releases with the same one make the same rows of the same state.
func ListShape(version string) string { return version[:max(strings.LastIndexByte(version, '#'), 0)] }

// HasFunctions tells whether the release of a has the functions that make the
// rows of b.
func HasFunctions(a, b *v.ListVersion) bool {
	shape := ListShape(b.GetVersion())
	return ListShape(a.GetVersion()) == shape || slices.Contains(a.GetFormers(), shape)
}

// SameState tells whether the state of the release of a gives the rows of b. With
// snapshots, the application names the version of its state and says so. Without
// them there is no name, and it is the same unless the version of the list says
// otherwise.
func SameState(a, b *v.ListVersion) bool {
	return a.GetSnapshots() == b.GetSnapshots() || a.GetSnapshots() == "" || b.GetSnapshots() == "" || slices.Contains(a.GetSameRowsAs(), b.GetSnapshots())
}

func knowsCases(a, b *v.ListVersion) bool {
	return !slices.ContainsFunc(b.GetCases(), func(c int32) bool { return !slices.Contains(a.GetCases(), c) })
}

// mixed tells whether two releases use the snapshots of each other while one of
// them does not know all events. Nobody can then tell which events the state of
// that one has.
func mixed(a, b *v.ListVersion) bool {
	return a.GetSnapshots() != "" && a.GetSnapshots() == b.GetSnapshots() && (!knowsCases(a, b) || !knowsCases(b, a))
}

// Makes tells whether commands of the release of a can store exactly the rows of
// b. Everything else would stay wrong when the release of a has gone, or give
// that of b another state than its own. The release of a leaves out the events
// that the one of b does not know, which it cannot say of an upcaster.
func Makes(a, b *v.ListVersion) bool {
	return HasFunctions(a, b) && a.GetConversion() == b.GetConversion() && SameState(a, b) && knowsCases(a, b) &&
		(knowsCases(b, a) || a.GetConversion() == "" && !mixed(a, b))
}

// Claims tells whether Makes holds only because the application says so, or because
// there is no name for the state of one of them.
func Claims(a, b *v.ListVersion) bool { return a.GetSnapshots() != b.GetSnapshots() && Makes(a, b) }

// Apart returns the versions of a list whose release cannot run beside that of
// l: commands of both decide on the list and neither can make the rows of both.
// They would refuse the decisions of each other again and again. With different
// upcasters only one of them can store events.
func Apart(c *v.EmissionContract, l *v.ListVersion) []*v.ListVersion {
	var apart []*v.ListVersion
	for _, o := range c.GetLists() {
		if l.GetDecides() && o.GetDecides() && o.GetStreamType() == l.GetStreamType() && o.GetList() == l.GetList() && o.GetVersion() != l.GetVersion() &&
			o.GetConversion() == l.GetConversion() && !beside(l, o) && !beside(o, l) {
			apart = append(apart, o)
		}
	}
	return apart
}

// beside also lets releases run with an upcaster when one of them has a new event.
// Nothing else is there for them.
func beside(a, b *v.ListVersion) bool {
	return Makes(a, b) || a.GetConversion() != "" && HasFunctions(a, b) && SameState(a, b)
}

// addLists adds the declared lists that the contract does not have. A list of a
// stream type without events is ready.
func addLists(next, declared *v.EmissionContract, running []string, has written) error {
	for _, l := range declared.GetLists() {
		if !slices.Contains(running, l.GetList()) && len(Apart(next, l)) > 0 {
			continue
		}
		same := func(o *v.ListVersion) bool {
			return o.GetStreamType() == l.GetStreamType() && o.GetList() == l.GetList()
		}
		if known := findList(next.GetLists(), l); known != nil || find(next, l.GetStreamType()) == nil {
			if known != nil {
				adoptUse(next, known, l)
			}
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

// adoptUse records how a release uses a version that is there. Releases with the
// same version can keep up different former ones, so none that is still in the
// contract is taken away.
func adoptUse(c *v.EmissionContract, known, declared *v.ListVersion) {
	formers := slices.Clone(declared.GetFormers())
	for _, f := range known.GetFormers() {
		if !slices.Contains(formers, f) && slices.ContainsFunc(c.GetLists(), func(o *v.ListVersion) bool {
			return o.GetStreamType() == known.GetStreamType() && o.GetList() == known.GetList() && ListShape(o.GetVersion()) == f
		}) {
			formers = append(formers, f)
		}
	}
	slices.Sort(formers)
	if !slices.Equal(formers, known.GetFormers()) {
		known.SetFormers(formers)
	}
	if declared.GetDecides() {
		known.SetDecides(true)
	}
}

// NewRule tells whether the contract does not say yet that commands decide on a
// declared list.
func NewRule(active, declared *v.EmissionContract) bool {
	return slices.ContainsFunc(declared.GetLists(), func(l *v.ListVersion) bool {
		known := findList(active.GetLists(), l)
		return l.GetDecides() && known != nil && !known.GetDecides()
	})
}

// NewUse tells whether the contract does not say yet how declared uses its lists.
func NewUse(active, declared *v.EmissionContract) bool {
	next := proto.CloneOf(active)
	for _, l := range declared.GetLists() {
		if known := findList(next.GetLists(), l); known != nil {
			adoptUse(next, known, l)
		}
	}
	return !proto.Equal(next, active)
}

func listKey(l *v.ListVersion) string { return fmt.Sprint("list/", l.GetNumber()) }

// changeLists installs other lists while the rest of the contract and a running
// operation stay as they are.
func changeLists(tx Tx, change func(next *v.EmissionContract) error) error {
	state, active, err := stopped(tx)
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

// dropTime limits one call. The caller goes on with another one.
const dropTime = 2 * time.Second

// dropRetired removes the rows of retired lists. Their numbers never come back,
// so it can go on where another call stopped.
func (s *Service) dropRetired(ctx context.Context) (more bool, err error) {
	gone := new(v.EmissionContract)
	if err := s.store.Read(ctx, func(get Get) error {
		proto.Reset(gone)
		_, err := load(get, retiredKey, gone)
		return err
	}); err != nil || len(gone.GetLists()) == 0 {
		return false, err
	}
	done := map[uint64]bool{}
	for deadline := time.Now().Add(dropTime); len(done) < len(gone.GetLists()); {
		l := gone.GetLists()[len(done)]
		left, err := s.store.DropRows(ctx, storedList(l))
		if err != nil {
			return false, err
		}
		if !left {
			done[l.GetNumber()] = true
		}
		if time.Now().After(deadline) {
			break
		}
	}
	return len(done) < len(gone.GetLists()), s.store.Update(ctx, func(tx Tx) error {
		// Every change locks the state first.
		if _, err := load(tx.Get, stateKey, new(v.EmissionState)); err != nil {
			return err
		}
		left := new(v.EmissionContract)
		if _, err := load(tx.Get, retiredKey, left); err != nil {
			return err
		}
		left.SetLists(slices.DeleteFunc(left.GetLists(), func(l *v.ListVersion) bool { return done[l.GetNumber()] }))
		return save(tx, retiredKey, left)
	})
}

func checkStreamRows(typ string, rows []*v.StreamRow) error {
	values, copies := 0, 0
	for i, c := range rows {
		if !cellatomic.ValidStream(typ, c.GetStreamId()) || i > 0 && rows[i-1].GetStreamId() >= c.GetStreamId() {
			return invalid("rows need stream IDs in their order")
		}
		if err := cellatomic.CheckRow(c.GetRow()); err != nil {
			return err
		}
		values += len(c.GetRow().GetIndexes())
		copies += cellatomic.RowCopies(c.GetRow())
	}
	if values > cellatomic.MaxClaims {
		return cellatomic.ClaimLimit()
	}
	if copies > cellatomic.MaxRowCopies {
		return cellatomic.RowLimit()
	}
	return nil
}

// storedRows names the rows as they are stored.
func storedRows(l *v.ListVersion, rows []*v.StreamRow) []*v.StreamRow {
	out := make([]*v.StreamRow, len(rows))
	for i, row := range rows {
		out[i] = proto.CloneOf(row)
		out[i].GetRow().SetList(storedList(l))
	}
	return out
}

// StoreRows stores rows that are newer than the ones that are there.
func (s *Service) StoreRows(ctx context.Context, r *v.StoreRowsRequest) (*v.StoreRowsResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	if err := checkStreamRows(r.GetStreamType(), r.GetRows()); err != nil {
		return nil, err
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
		return tx.StoreRows(r.GetStreamType(), storedRows(l, r.GetRows()), r.HasFill())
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
	return out, nil
}

func checkKey(l *v.ListVersion) string { return fmt.Sprint("list-check/", l.GetNumber()) }

// CheckRows finds rows that the caller makes in another way than they are stored.
func (s *Service) CheckRows(ctx context.Context, r *v.CheckRowsRequest) (*v.CheckRowsResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	if err := checkStreamRows(r.GetStreamType(), r.GetRows()); err != nil {
		return nil, err
	}
	if len(r.GetPage().GetNextCursor()) > 4096 {
		return nil, invalid("the cursor is too long")
	}
	want := v.ListVersion_builder{StreamType: r.GetStreamType(), List: r.GetList(), Version: r.GetVersion()}.Build()
	var out *v.CheckRowsResponse
	err := s.store.Update(ctx, func(tx Tx) error {
		_, active, err := current(tx.Get)
		if err != nil {
			return err
		}
		l := findList(active.GetLists(), want)
		if l == nil {
			return Refused("the emission contract does not have the list %q in the version %q", r.GetList(), r.GetVersion())
		}
		check := new(v.RowCheck)
		if _, err := load(tx.Get, checkKey(l), check); err != nil {
			return err
		}
		out = v.CheckRowsResponse_builder{Check: check}.Build()
		if !r.HasPage() && len(r.GetRows()) == 0 {
			return nil
		}
		if !l.GetReady() {
			return connect.Errorf(connect.CodeUnavailable, "the list %q does not have the rows of all stored events yet", r.GetList())
		}
		found, err := tx.Differ(r.GetStreamType(), storedRows(l, r.GetRows()))
		if err != nil {
			return err
		}
		out.SetDifferent(found.Different)
		out.SetMoved(found.Moved)
		out.SetOutdated(found.Outdated)
		if !r.HasPage() || check.GetCursor() != r.GetPage().GetCursor() {
			return nil // Another process is ahead.
		}
		check.SetCursor(r.GetPage().GetNextCursor())
		if r.GetPage().GetDone() {
			check.SetCursor("")
		}
		check.SetCheckedAt(timestamppb.Now())
		return save(tx, checkKey(l), check)
	})
	return out, err
}

const usesKey = "list-uses"

// unused returns the numbers of the lists that go, and tells of the others
// whether commands decide on them. It records the use of the declared ones. A
// list that nobody has recorded counts from now on.
func unused(tx Tx, active, declared *v.EmissionContract, unusedFor time.Duration) (gone, decides map[uint64]bool, err error) {
	uses := new(v.ListUses)
	if _, err := load(tx.Get, usesKey, uses); err != nil {
		return nil, nil, err
	}
	gone, decides = map[uint64]bool{}, map[uint64]bool{}
	decided := map[uint64]*timestamppb.Timestamp{}
	now, used := time.Now(), map[uint64]*timestamppb.Timestamp{}
	for _, l := range active.GetLists() {
		n := l.GetNumber()
		at := uses.GetUsedAt()[n]
		own := findList(declared.GetLists(), l)
		mine := own != nil
		if mine || at == nil {
			at = timestamppb.New(now)
		}
		if !mine && find(declared, l.GetStreamType()) != nil && now.Sub(at.AsTime()) >= unusedFor {
			gone[n] = true
			continue
		}
		used[n] = at
		at = uses.GetDecidedAt()[n]
		if own.GetDecides() || l.GetDecides() && at == nil {
			at = timestamppb.New(now)
		}
		if at != nil && (own.GetDecides() || find(declared, l.GetStreamType()) == nil || now.Sub(at.AsTime()) < unusedFor) {
			decides[n], decided[n] = true, at
		}
	}
	uses.SetUsedAt(used)
	uses.SetDecidedAt(decided)
	return gone, decides, save(tx, usesKey, uses)
}

// RetireLists removes the versions that the caller does not have and nobody has
// used for the given time.
func (s *Service) RetireLists(ctx context.Context, r *v.RetireListsRequest) (*v.RetireListsResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	declared, err := Normalize(r.GetDeclared())
	if err != nil {
		return nil, err
	}
	if r.GetUnusedFor().AsDuration() < 0 {
		return nil, invalid("a list cannot be unused for less than no time")
	}
	err = s.store.Update(ctx, func(tx Tx) error {
		_, active, err := current(tx.Get)
		if err != nil {
			return err
		}
		gone, decides, err := unused(tx, active, declared, r.GetUnusedFor().AsDuration())
		if err != nil || len(gone) == 0 && !slices.ContainsFunc(active.GetLists(), func(l *v.ListVersion) bool { return l.GetDecides() != decides[l.GetNumber()] }) {
			return err // The writers have nothing to wait for.
		}
		return changeLists(tx, func(next *v.EmissionContract) error {
			next.SetLists(slices.DeleteFunc(next.GetLists(), func(l *v.ListVersion) bool { return gone[l.GetNumber()] }))
			for _, l := range next.GetLists() {
				if l.GetDecides() != decides[l.GetNumber()] {
					l.SetDecides(decides[l.GetNumber()])
				}
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	more, err := s.dropRetired(ctx)
	if err != nil {
		return nil, err
	}
	return v.RetireListsResponse_builder{More: more}.Build(), nil
}
