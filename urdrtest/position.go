package urdrtest

import (
	"encoding/binary"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/store"
)

// orderKeys gives the nth event of a shard its key, counted from 1. Tests
// replace it to show that nothing else depends on the keys of a storage.
type orderKeys struct {
	encode func(n uint64) string
	decode func(key string) (n uint64, ok bool)
}

var numberKeys = orderKeys{
	encode: func(n uint64) string { return string(binary.BigEndian.AppendUint64(nil, n)) },
	decode: func(key string) (uint64, bool) {
		if len(key) != 8 {
			return 0, false
		}
		n := binary.BigEndian.Uint64([]byte(key))
		return n, n > 0
	},
}

func (c *Cluster) position(shard int, n uint64) string {
	return store.Position{Source: c.source, Shard: shard, Key: c.keys.encode(n)}.String()
}

// place refuses a position that this Cell could not have issued.
func (c *Cluster) place(position string) (shard int, n uint64, err error) {
	if shard, err = c.ShardOf(position); err != nil {
		return 0, 0, err
	}
	at, err := store.ParsePosition(position)
	n, ok := c.keys.decode(at.Key)
	if err != nil || !ok {
		return 0, 0, connect.NewError(connect.CodeInvalidArgument, "invalid position")
	}
	return shard, n, nil
}

// checkResume refuses positions that this Cell could not have issued.
func (c *Cluster) checkResume(positions []string) error {
	for _, p := range positions {
		if _, _, err := c.place(p); err != nil {
			return err
		}
	}
	return nil
}

// sequence reads the place of a stored event.
func (c *Cluster) sequence(rec *v.ClusterRecord) uint64 {
	_, n, err := c.place(rec.GetPosition())
	if err != nil {
		panic(err)
	}
	return n
}
