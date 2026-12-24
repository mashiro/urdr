// Package cellstate shares version checks and storage operations for worker data.
package cellstate

import (
	"bytes"
	"math"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Validate checks the shard and key space before opening a transaction.
func Validate(shards int, j int32, keys ...string) error {
	if j < 0 || int(j) >= shards {
		return connect.NewError(connect.CodeInvalidArgument, "invalid state shard")
	}
	for _, k := range keys {
		if k == "" || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return connect.NewError(connect.CodeInvalidArgument, "invalid state key")
		}
	}
	return nil
}

// CheckApply validates the changes of an ApplyState call. Effects and timers
// have calls of their own, which check who may change them and keep their
// entries consistent.
func CheckApply(shards int, r *v.ApplyStateRequest) error {
	keys := Keys(r)
	for _, k := range keys {
		for _, owned := range []string{EffectPrefix, SettledPrefix, OutstandingPrefix, TimerPrefix, timedPrefix, duePrefix} {
			if strings.HasPrefix(k, owned) {
				return connect.Errorf(connect.CodeFailedPrecondition, "%s entries have a call of their own", owned)
			}
		}
	}
	return Validate(shards, r.GetShard(), keys...)
}

// Keys collects the distinct keys in request order.
func Keys(r interface{ GetChanges() []*v.StateChange }) []string {
	var keys []string
	seen := make(map[string]bool)
	for _, change := range r.GetChanges() {
		if k := change.GetKey(); !seen[k] {
			seen[k] = true
			keys = append(keys, k)
		}
	}
	return keys
}

// Entries preserves missing keys and duplicates in a point read.
func Entries(keys []string, current map[string]*v.StateEntry) []*v.StateEntry {
	out := make([]*v.StateEntry, len(keys))
	for i, k := range keys {
		e := current[k]
		out[i] = v.StateEntry_builder{Key: k, Version: e.GetVersion(), Value: bytes.Clone(e.GetValue())}.Build()
	}
	return out
}

// Update stages changes in order. The caller commits only after every
// condition holds against the snapshot and any preceding changes.
func Update(current map[string]*v.StateEntry, r *v.ApplyStateRequest) (map[string]*v.StateEntry, error) {
	if r.GetOmissionContract() != "" && (r.GetSubscriber() == "" || !r.HasGeneration()) {
		return nil, connect.NewError(connect.CodeInvalidArgument, "an omission needs a subscriber and generation")
	}
	next := map[string]*v.StateEntry{}
	for _, change := range r.GetChanges() {
		k := change.GetKey()
		if strings.HasPrefix(k, ActionStepPrefix) && !change.GetDelete() {
			return nil, connect.NewError(connect.CodeFailedPrecondition, "Action steps require a delivery grant")
		}
		old, ok := next[k]
		if !ok {
			old = current[k]
		}
		version := old.GetVersion()
		want := change.GetIfVersion()
		if want < -1 {
			return nil, connect.NewError(connect.CodeInvalidArgument, "invalid state version")
		}
		if want >= 0 && uint64(want) != version {
			return nil, connect.NewError(connect.CodeAborted, "state version changed")
		}
		if change.GetDelete() {
			next[k] = nil
			continue
		}
		if version >= math.MaxInt64 {
			return nil, connect.NewError(connect.CodeResourceExhausted, "state version exhausted")
		}
		next[k] = v.StateEntry_builder{Key: k, Version: version + 1, Value: bytes.Clone(change.GetValue())}.Build()
	}
	return next, nil
}
