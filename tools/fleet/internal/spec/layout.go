package spec

import (
	"strings"
	"time"
)

// Layout is what the controller and the agents need to know about the
// hosts of any workload.
type Layout interface {
	Validate() error
	// Types lists one instance type per rank.
	Types() []string
	// Name returns a rank's role and index, such as app-1.
	Name(rank int) string
	// Receiver returns the rank that runs the otelop receiver, if any.
	Receiver() (int, bool)
	// Limit is the time from the first request to forced termination.
	Limit() time.Duration
}

// RoleOf returns the role of a rank without its index.
func RoleOf(l Layout, rank int) string {
	role, _, _ := strings.Cut(l.Name(rank), "-")
	return role
}

// Receiver returns the rank of the dedicated otelop host.
func (c Cart) Receiver() (int, bool) {
	return c.DB.Count + c.App.Count + c.K6.Count, c.Otelop.Count == 1
}

// Limit is the cart workload's fixed hour.
func (c Cart) Limit() time.Duration { return time.Hour }

var _, _ Layout = Cart{}, FDB{}
