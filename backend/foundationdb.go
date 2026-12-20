package backend

import "github.com/mashiro/urdr/store/foundationdb"

// FoundationDB opens a connected App on a FoundationDB domain. The first
// open binds the domain to its source, shard count and stream types; later
// opens must use the same values.
type FoundationDB struct {
	// ClusterFile is the path of the FoundationDB cluster file; empty uses
	// the client's default. Use a file for urdr alone: Open sets a
	// five-second transaction timeout and a retry limit on its handle.
	ClusterFile string
	// Domain names the logical database inside the cluster.
	Domain string
	// Source is the durable identity of the domain's log. Never use it for
	// a domain in another database.
	Source string
	// Shards is the number of log shards, 1 to 256, fixed on first open.
	Shards int
	// StreamTypes lists every stream type the App registers with
	// urdr.NewStream, fixed on first open. Registering another panics.
	StreamTypes []string
	// Options configure the client, for example
	// foundationdb.WithOutcomeRetention.
	Options []foundationdb.Option
}
