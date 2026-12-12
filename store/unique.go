package store

import "context"

// UniqueOp is a set of cross-stream uniqueness claims and releases applied
// atomically inside Append's transaction.
type UniqueOp struct {
	Namespace  string
	Stream     StreamRef
	Claim      []string
	Release    []string
	ReleaseAll bool
}

// Uniques queries first-class cross-stream uniqueness claims (urdr.Unique).
type Uniques interface {
	// LookupUnique returns the stream owning value in namespace, if any.
	LookupUnique(ctx context.Context, namespace, value string) (StreamRef, bool, error)
}
