package emission

import (
	"context"
	"fmt"
	"sync/atomic"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// Definitions keeps the newest version of the contract that a process has seen.
// A version never changes, so only its number has to be read again.
type Definitions struct{ latest atomic.Pointer[Definition] }

// Version returns the definition of a version. get reads records in the
// caller's transaction.
func (s *Definitions) Version(version uint64, get Get) (*Definition, error) {
	if d := s.latest.Load(); d != nil && d.Version() == version {
		return d, nil
	}
	state, contract := first(), new(v.EmissionContract)
	if version != FirstVersion {
		key := versionKey + fmt.Sprint(version)
		if found, err := load(get, key, state); err != nil || !found || state.GetVersion() != version {
			return nil, cmpErr(err, damaged(key))
		}
		var err error
		if contract, err = readContract(get, state.GetContractId()); err != nil {
			return nil, err
		}
	}
	d := Compile(state, contract)
	for old := s.latest.Load(); old == nil || old.Version() < version; old = s.latest.Load() {
		if s.latest.CompareAndSwap(old, d) {
			break
		}
	}
	return d, nil
}

// Known returns the newest version that this process has seen, or else the
// active one. The caller compares its number with the control records.
func (s *Definitions) Known(ctx context.Context, store Store) (*Definition, error) {
	if d := s.latest.Load(); d != nil {
		return d, nil
	}
	return s.Load(ctx, store)
}

// Load reads the active definition in a transaction of its own.
func (s *Definitions) Load(ctx context.Context, store Store) (*Definition, error) {
	var d *Definition
	err := store.Read(ctx, func(get Get) error {
		state, _, err := current(get)
		if err == nil {
			d, err = s.Version(state.GetVersion(), get)
		}
		return err
	})
	return d, err
}
