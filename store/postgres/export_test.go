package postgres

import "time"

// SetClock replaces the clock an append records its events at.
func (s *Store) SetClock(now func() time.Time) { s.now = now }
