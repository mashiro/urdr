package urdrtest

import (
	"context"
	"encoding/binary"

	"connectrpc.com/connect/v2"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellatomic"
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
	return c.log.At(shard, c.keys.encode(n))
}

// place refuses a position that this Cell could not have issued.
func (c *Cluster) place(position string) (shard int, n uint64, err error) {
	at, err := c.log.Place(position)
	if err != nil {
		return 0, 0, err
	}
	n, ok := c.keys.decode(at.Key)
	if !ok {
		return 0, 0, connect.NewError(connect.CodeInvalidArgument, "invalid position")
	}
	return at.Shard, n, nil
}

// refuse returns the error for a token or a position that err refused.
func (c *Cluster) refuse(ctx context.Context, err error) error {
	return cellatomic.Refusal(ctx, err, func(context.Context) error {
		if err := c.lock(); err != nil {
			return err
		}
		c.mu.Unlock()
		return nil
	})
}

// checkResume refuses positions that this Cell could not have issued.
func (c *Cluster) checkResume(ctx context.Context, positions []string) error {
	for _, p := range positions {
		if _, _, err := c.place(p); err != nil {
			return c.refuse(ctx, err)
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
