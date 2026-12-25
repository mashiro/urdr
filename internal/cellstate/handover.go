package cellstate

import (
	"slices"
	"strings"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// GroupKey returns the key under which a group keeps what another one keeps
// under key: the failure of a shard with its skips, or a parked stream. It is
// empty for a key of anything else. All keys of a group start with Failing, and
// so can those of a group with a longer name.
func GroupKey(key, from, to string) string {
	if key == Failing(from) {
		return Failing(to)
	}
	if rest, ok := strings.CutPrefix(key, ParkedRoot(from)); ok {
		return ParkedRoot(to) + rest
	}
	return ""
}

// CopyEntry gives an entry with a GroupKey to a group that splits off. It goes
// on where the first one stopped, so the versions and skips stay as they are.
// The failure counts in no generation, so that the new group tries again. The
// result is nil for an entry that is not the one of the group itself.
func CopyEntry(e *v.StateEntry, from, to string) (*v.StateChange, error) {
	key := GroupKey(e.GetKey(), from, to)
	if key == "" {
		return nil, nil
	}
	var f Failure
	if err := Decode(e, &f); err != nil {
		return nil, err
	}
	f.Generation = 0
	return Put(key, f, Any), nil
}

// ReservedEntry tells whether an entry is a failure of the group that an
// operator has begun to omit.
func ReservedEntry(e *v.StateEntry, name string) (bool, error) {
	if GroupKey(e.GetKey(), name, name) == "" {
		return false, nil
	}
	var f Failure
	err := Decode(e, &f)
	return f.Reserved(), err
}

// Processes tells whether a group has the handler of a processing ID for the
// events of a stream type.
func Processes(g *v.GroupContract, id, streamType string) bool {
	return slices.ContainsFunc(g.GetHandlers(), func(h *v.GroupHandler) bool {
		return h.GetProcessingId() == id && h.GetStreamType() == streamType
	})
}
