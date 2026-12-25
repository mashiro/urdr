package cellatomic

import (
	"bytes"
	"slices"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

const (
	// MaxRow limits the encoded row of a list.
	MaxRow = 64 << 10
	// MaxIndexes limits the indexes of a list, with the list as a whole.
	MaxIndexes = 16
	// MaxRowPage limits the rows of a page.
	MaxRowPage = 1000
	// MaxRowBytes limits what a page of rows carries.
	MaxRowBytes = 1 << 20
	// MaxRowCopies limits what one transaction writes to lists. Each index has a
	// copy of the row.
	MaxRowCopies = 4 << 20
	// MaxOutdated limits the outdated rows beside a page.
	MaxOutdated = 256
)

// ValidRowValue checks a value to find or sort rows by. It can be empty.
func ValidRowValue(s string) bool {
	return len(s) <= 512 && !strings.ContainsRune(s, 0) && utf8.ValidString(s)
}

func validVersion(s string) bool { return s == "" || ValidName(s) }

// ValidIndex checks the name of an index. The empty one has the whole list.
func ValidIndex(s string) bool { return s == "" || ValidName(s) && len(s) <= 255 }

// RowCopies returns how many bytes a row takes in all indexes.
func RowCopies(r *v.RowChange) int { return len(r.GetData()) * len(r.GetKeys()) }

// RowLimit reports rows that exceed MaxRowCopies.
func RowLimit() error {
	return connect.Errorf(connect.CodeResourceExhausted, "the rows of one transaction have more than %d bytes, counted for each index of their lists", MaxRowCopies)
}

// CheckRow validates the row of one stream.
func CheckRow(r *v.RowChange) error {
	n := len(r.GetIndexes())
	if !ValidNamespace(r.GetList()) || !validVersion(r.GetVersion()) || n == 0 || n > MaxIndexes || len(r.GetKeys()) > n {
		return invalid()
	}
	if len(r.GetData()) > MaxRow {
		return connect.Errorf(connect.CodeResourceExhausted, "a row of the list %q has %d bytes, more than %d", r.GetList(), len(r.GetData()), MaxRow)
	}
	// The whole list has every row.
	if r.GetIndexes()[0] != "" || len(r.GetKeys()) > 0 && RowKey(r, "") == nil {
		return invalid()
	}
	names := map[string]bool{}
	for _, index := range r.GetIndexes() {
		if !ValidIndex(index) || names[index] {
			return invalid()
		}
		names[index] = true
	}
	for _, k := range r.GetKeys() {
		// A name that is left has no second key.
		if !names[k.GetIndex()] || !ValidRowValue(k.GetValue()) || !ValidRowValue(k.GetSort()) {
			return invalid()
		}
		delete(names, k.GetIndex())
	}
	return nil
}

// VersionAfter returns the version of the stream once the decision is stored.
func VersionAfter(d *v.CommitDecisionRequest) uint64 {
	return d.GetExpectedVersion() + uint64(len(d.GetEvents()))
}

// SameRow tells whether two rows are the same in every index.
func SameRow(a, b *v.RowChange) bool {
	if len(a.GetKeys()) != len(b.GetKeys()) || !bytes.Equal(a.GetData(), b.GetData()) {
		return false
	}
	return !slices.ContainsFunc(a.GetKeys(), func(k *v.RowKey) bool {
		o := RowKey(b, k.GetIndex())
		return o == nil || o.GetValue() != k.GetValue() || o.GetSort() != k.GetSort()
	})
}

// RowKey returns where the row is in an index, or nil if it is not there.
func RowKey(r *v.RowChange, index string) *v.RowKey {
	i := slices.IndexFunc(r.GetKeys(), func(k *v.RowKey) bool { return k.GetIndex() == index })
	if i < 0 {
		return nil
	}
	return r.GetKeys()[i]
}

// CheckList validates a request for a page and returns its size.
func CheckList(r *v.ListRowsRequest) (int, error) {
	if !ValidNamespace(r.GetList()) || !validVersion(r.GetVersion()) || !ValidIndex(r.GetIndex()) || !ValidRowValue(r.GetValue()) ||
		r.HasAfter() && (!ValidRowValue(r.GetAfter().GetSort()) || !ValidName(r.GetAfter().GetStreamId())) || r.GetLimit() < 0 || r.GetLimit() > MaxRowPage ||
		r.GetOutdatedAfter() != "" && !ValidName(r.GetOutdatedAfter()) {
		return 0, invalid()
	}
	if r.GetLimit() == 0 {
		return 100, nil
	}
	return int(r.GetLimit()), nil
}

// RowPage collects a page. Add returns false for the first row that is not on
// it, and has then recorded that there are more.
type RowPage struct {
	Limit int
	Out   v.ListRowsResponse
	bytes int
}

// Add appends a row while the page has room. It always takes the first one.
func (p *RowPage) Add(sort, id string, data []byte) bool {
	n := len(p.Out.GetRows())
	if n == p.Limit || n > 0 && p.bytes+len(data) > MaxRowBytes {
		p.Out.SetMore(true)
		return false
	}
	p.bytes += len(data)
	p.Out.SetRows(append(p.Out.GetRows(), v.ListedRow_builder{StreamId: id, Sort: sort, Data: data}.Build()))
	return true
}

// AddOutdated appends the next outdated row. It returns false for the one that
// is too many, and the page has no rows then.
func (p *RowPage) AddOutdated(id string, version uint64) bool {
	if len(p.Out.GetOutdated()) == MaxOutdated {
		p.Out.SetMoreOutdated(true)
		return false
	}
	p.Out.SetOutdated(append(p.Out.GetOutdated(), v.OutdatedRow_builder{StreamId: id, Version: version}.Build()))
	return true
}
