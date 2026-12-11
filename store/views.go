package store

import "context"

// IndexKind is the scalar column type of a managed view's secondary index.
type IndexKind int

const (
	IndexString IndexKind = iota
	IndexInt64
	IndexBool
	IndexTime
)

// ViewIndex declares a secondary index column on a managed view table.
type ViewIndex struct {
	Name string
	Kind IndexKind
}

// ViewSpec describes a managed view table for a specific schema version.
type ViewSpec struct {
	Name    string
	Version int64
	Indexes []ViewIndex
}

// ViewRow is a row written to or read from a managed view table.
type ViewRow struct {
	Key  string
	Data []byte
	// Indexes holds the extracted scalar values for each declared ViewIndex,
	// keyed by ViewIndex.Name (string, int64, bool, or time.Time).
	Indexes map[string]any
}

// ViewMutation is a batch of upserts and deletes targeting one version of a
// managed view table.
type ViewMutation struct {
	View    string
	Version int64
	Indexes []ViewIndex
	Upserts []ViewRow
	Deletes []string
}

// ViewRangeOp is a comparison operator applied to an index or key bound.
type ViewRangeOp int

const (
	OpNone ViewRangeOp = iota
	OpEq
	OpGt
	OpGte
	OpLt
	OpLte
)

// ViewQuery selects rows from a managed view with deterministic keyset
// pagination.
type ViewQuery struct {
	View string
	// Version is the view version to query, or 0 for the active version.
	Version int64
	// Index is the secondary index name to sort/filter by, or "" for primary
	// key order.
	Index string
	// IndexKind is the scalar type of Index when Index != "".
	IndexKind IndexKind
	Desc      bool
	MinOp     ViewRangeOp
	MinVal    any
	MaxOp     ViewRangeOp
	MaxVal    any
	// Keyset cursor from the last row of the previous page.
	HasAfter bool
	AfterKey string
	AfterVal any
	Limit    int
}

// Views manages urdr's typed materialized view tables (StreamView and View),
// their declared secondary indexes, batched mutations, keyset-paginated
// queries, and blue-green active version pointers.
type Views interface {
	// EnsureViews creates the versioned table and secondary indexes of each
	// of specs that do not exist yet, initializes the active version pointer
	// of each view that has none, and returns the active version of each
	// view: what a process does when it starts. It changes nothing, and
	// waits for no writer of a view, when all of them exist.
	EnsureViews(ctx context.Context, specs []ViewSpec) (map[string]int64, error)

	// ActiveViewVersion returns the active version currently serving queries
	// for view, or (0, false, nil) when none is recorded yet.
	ActiveViewVersion(ctx context.Context, view string) (int64, bool, error)

	// ActivateView atomically sets the active version serving queries for
	// view, unless a newer version is active already.
	ActivateView(ctx context.Context, view string, version int64) error

	// GetView reads one row by key from view (using the active version when
	// version is 0).
	GetView(ctx context.Context, view string, version int64, key string) ([]byte, bool, error)

	// GetViews reads the requested keys in one batch, resolving version 0 once
	// to the active version. Missing keys are omitted, duplicates collapse to
	// one entry, and an empty request returns an empty map without storage I/O.
	GetViews(ctx context.Context, view string, version int64, keys []string) (map[string][]byte, error)

	// GetViewsTx prefetches multiple rows by key inside tx for batched view
	// updates.
	GetViewsTx(ctx context.Context, tx Tx, view string, version int64, keys []string) (map[string][]byte, error)

	// ApplyViewsTx writes batched upserts and deletes inside tx.
	ApplyViewsTx(ctx context.Context, tx Tx, mutations []ViewMutation) error

	// ListView reads rows matching q in deterministic order with keyset
	// pagination.
	ListView(ctx context.Context, q ViewQuery) ([]ViewRow, error)

	// ResetView empties the versioned table inside tx.
	ResetView(ctx context.Context, tx Tx, view string, version int64) error
}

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
