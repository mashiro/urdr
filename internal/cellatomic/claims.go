package cellatomic

import (
	"cmp"
	"maps"
	"strconv"
	"strings"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// MaxClaims bounds the work of one command, including both streams.
const MaxClaims = 256

// SweepSize limits the number of stale values removed in a transaction.
const SweepSize = 64

// Scope identifies an independently releasable group of claims.
type Scope struct {
	Stream    store.StreamRef
	Namespace string
}

// Targets lists only the keys named in the command. A release of a
// namespace changes its generation without expanding it into values.
func Targets(r *v.CommitAtomicRequest) (map[Key]bool, map[Scope]bool) {
	keys, reset := make(map[Key]bool), make(map[Scope]bool)
	for _, u := range r.GetUniques() {
		if u.GetReleaseAll() {
			reset[Scope{Ref(r.GetDecisions()[u.GetStreamIndex()]), u.GetNamespace()}] = true
		}
		for _, values := range [][]string{u.GetClaim(), u.GetRelease()} {
			for _, value := range values {
				keys[Key{u.GetNamespace(), value}] = true
			}
		}
	}
	return keys, reset
}

// generationMark separates a namespace from its generation in storage.
const generationMark = "\x1f"

// ValidNamespace checks a namespace of unique values.
func ValidNamespace(s string) bool { return ValidName(s) && !strings.Contains(s, generationMark) }

// StoredNamespace is the name that a version of a list has its rows under.
func StoredNamespace(namespace string, generation uint64) string {
	if generation == 0 {
		return namespace
	}
	return namespace + generationMark + strconv.FormatUint(generation, 10)
}

// Key identifies a value in the cell-wide claim index.
type Key struct{ Namespace, Value string }

// Compare orders keys by namespace and then by value.
func (k Key) Compare(o Key) int {
	return cmp.Or(cmp.Compare(k.Namespace, o.Namespace), cmp.Compare(k.Value, o.Value))
}

// ClaimLimit reports a command exceeding the claim budget.
func ClaimLimit() error {
	return connect.NewError(connect.CodeResourceExhausted, "at most 256 unique operations per command, list entries included. A stream can own any number of values.")
}

// CheckLookup validates the same key components accepted by CommitAtomic.
func CheckLookup(r *v.LookupUniqueRequest) error {
	if !ValidNamespace(r.GetNamespace()) || !ValidName(r.GetValue()) {
		return invalid()
	}
	return nil
}

// Changes stages releases and claims in event order. The map must include
// the active owner of each explicitly addressed value, if any.
func Changes(current map[Key]store.StreamRef, r *v.CommitAtomicRequest) (map[Key]store.StreamRef, error) {
	next := maps.Clone(current)
	for _, u := range r.GetUniques() {
		ref := Ref(r.GetDecisions()[u.GetStreamIndex()])
		if u.GetReleaseAll() {
			for k, owner := range next {
				if k.Namespace == u.GetNamespace() && owner == ref {
					delete(next, k)
				}
			}
		}
		for _, value := range u.GetRelease() {
			k := Key{u.GetNamespace(), value}
			if next[k] == ref {
				delete(next, k)
			}
		}
		for _, value := range u.GetClaim() {
			k := Key{u.GetNamespace(), value}
			if owner, ok := next[k]; ok && owner != ref {
				return nil, connect.NewError(connect.CodeAlreadyExists, "value already claimed")
			}
			next[k] = ref
		}
	}
	return next, nil
}
