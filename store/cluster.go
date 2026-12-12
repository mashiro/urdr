package store

// Cluster routes a single stream type to independent, fenced stores.
// Owner is a local hint. Each store must reject reads and writes to a
// partition it no longer owns. A source ID always identifies the same log.
type Cluster interface {
	StreamType() string
	// Ready reports whether any database was reachable at the last probe.
	Ready() bool
	Owner(StreamRef) (source string, db Store, err error)
	// Sources returns a snapshot keyed by durable source ID and a channel
	// closed on the next addition. Existing logs remain available for delivery.
	Sources() (map[string]Store, <-chan struct{})
}
