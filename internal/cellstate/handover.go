package cellstate

import (
	"strings"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// GroupPrefixes lists where a shard keeps what a group has not finished: the
// failure of the shard with its skips, and the parked streams.
func GroupPrefixes(name string) []string {
	return []string{Failing(name), ParkedRoot(name)}
}

// CopyEntry gives an entry under GroupPrefixes to a group that splits off. It
// goes on where the first one stopped, so the versions and skips stay as they
// are. The failure counts in no generation, so that the new group tries again.
// The result is nil for an entry that is not the one of the group itself.
func CopyEntry(e *v.StateEntry, from, to string) (*v.StateChange, error) {
	key := Failing(to)
	if e.GetKey() != Failing(from) {
		rest, ok := strings.CutPrefix(e.GetKey(), ParkedRoot(from))
		if !ok {
			return nil, nil
		}
		key = ParkedRoot(to) + rest
	}
	var f Failure
	if err := Decode(e, &f); err != nil {
		return nil, err
	}
	f.Generation = 0
	return Put(key, f, Any), nil
}

// OpenEffects groups the effects of a subscriber without a known outcome on a
// shard. An owner cannot change before the list is empty.
func OpenEffects(name string) string { return EffectPrefix + "open/" + Component(name) + "/" }
