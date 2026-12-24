package store

import "hash/fnv"

// DefaultShards is the default number of logical event log shards.
const DefaultShards = 64

// Shard maps a stream deterministically to a logical shard in [0, shards).
func Shard(stream StreamRef, shards int) int {
	if shards <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(stream.Type))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(stream.ID))
	return int(h.Sum32() % uint32(shards))
}
