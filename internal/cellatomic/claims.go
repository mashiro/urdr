package cellatomic

import (
	"maps"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// MaxClaims bounds the number of operations in a decision and the
// resulting ownership per stream, so a bulk release fits one transaction.
const MaxClaims = 256

// Key identifies a value in the cell-wide claim index.
type Key struct{ Namespace, Value string }

// ClaimLimit reports a command or stream exceeding the claim budget.
func ClaimLimit() error {
	return connect.NewError(connect.CodeResourceExhausted, "at most 256 unique operations per command and 256 values per stream")
}

// CheckLookup validates the same key components accepted by CommitAtomic.
func CheckLookup(r *v.LookupUniqueRequest) error {
	if !valid(r.GetNamespace()) || !valid(r.GetValue()) {
		return invalid()
	}
	return nil
}

// Changes stages releases and claims in event order. The map must include
// every value owned by participants and every explicitly addressed value.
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
	for _, d := range r.GetDecisions() {
		ref := Ref(d)
		count := 0
		for _, owner := range next {
			if ref == owner {
				count++
			}
		}
		if count > MaxClaims {
			return nil, ClaimLimit()
		}
	}
	return next, nil
}
