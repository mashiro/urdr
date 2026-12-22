// Package dburl distinguishes validation failures from connection errors.
package dburl

import "errors"

// ErrInvalid marks a URL rejected before connecting to a database.
var ErrInvalid = errors.New("invalid database URL")
