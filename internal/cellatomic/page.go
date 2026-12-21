package cellatomic

import (
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

// PageBudget reserves half the default RPC limit for framing, snapshots
// and delivery metadata. The zero value starts an empty page.
type PageBudget int

// Add reports whether the next record fits, always allowing progress.
func (b *PageBudget) Add(rec *v.ClusterRecord) bool {
	n := PageBudget(proto.Size(rec) + 5)
	if *b != 0 && *b+n > 2<<20 {
		return false
	}
	*b += n
	return true
}

// Page keeps the first records in traversal order.
func Page(records []*v.ClusterRecord) []*v.ClusterRecord {
	var b PageBudget
	for i, r := range records {
		if !b.Add(r) {
			return records[:i]
		}
	}
	return records
}

// Latest keeps the newest suffix of an ascending page.
func Latest(records []*v.ClusterRecord) []*v.ClusterRecord {
	var b PageBudget
	for i := len(records) - 1; i >= 0; i-- {
		if !b.Add(records[i]) {
			return records[i+1:]
		}
	}
	return records
}
