package urdrtest

import "time"

// SetClock replaces the clock before the Cluster is used.
func (c *Cluster) SetClock(now func() time.Time) { c.now = now }
