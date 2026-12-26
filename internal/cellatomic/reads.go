package cellatomic

import (
	"cmp"
	"crypto/sha256"
	"slices"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// MaxReads limits the values of lists that one command decides on.
const MaxReads = 16

// RowsDigest identifies the rows that a list has under one value.
func RowsDigest(rows []*v.ListedRow) []byte {
	rows = slices.Clone(rows)
	slices.SortFunc(rows, func(a, b *v.ListedRow) int { return cmp.Compare(a.GetStreamId(), b.GetStreamId()) })
	h := sha256.New()
	for _, r := range rows {
		data := sha256.Sum256(r.GetData())
		h.Write([]byte(r.GetStreamId()))
		h.Write([]byte{0})
		h.Write(data[:])
	}
	return h.Sum(nil)
}

// RowsChanged refuses a command that was decided on other rows.
func RowsChanged() error {
	return WithReason(connect.NewError(connect.CodeAborted, "the rows that the command was decided on have changed"), RowsChangedReason)
}

// RowsOutdated refuses a command that was decided on rows which may not be the
// ones of the stored events.
func RowsOutdated() error {
	return WithReason(connect.NewError(connect.CodeAborted, "the list that the command was decided on has outdated rows"), RowsOutdatedReason)
}
