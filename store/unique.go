package store

// UniqueOp is a set of cross-stream uniqueness claims and releases applied
// atomically inside Append's transaction.
type UniqueOp struct {
	Namespace  string
	Stream     StreamRef
	Claim      []string
	Release    []string
	ReleaseAll bool
}
