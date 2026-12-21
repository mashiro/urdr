package engine

import (
	"github.com/mashiro/urdr/store"
)

// ApplyError identifies the event blocking reactor progress.
type ApplyError struct {
	Key store.EventKey
	Err error
}

func (e ApplyError) Error() string { return e.Err.Error() }
func (e ApplyError) Unwrap() error { return e.Err }
