package urdrtest

import (
	"encoding/binary"
	"strings"
	"time"
)

// UseSparseKeys gives the events of an unused Cell keys of many lengths with
// gaps between them, unlike those of any other storage.
func (c *Cluster) UseSparseKeys() {
	const step = 7919
	encode := func(n uint64) string {
		number := strings.TrimLeft(string(binary.BigEndian.AppendUint64(nil, n*step)), "\x00")
		// The length comes first, so that a longer number sorts after a shorter one.
		return string([]byte{byte(len(number))}) + number + strings.Repeat("\xff", int(n%5)*40)
	}
	c.keys = orderKeys{
		encode: encode,
		decode: func(key string) (uint64, bool) {
			if key == "" || int(key[0]) > 8 || len(key) < 1+int(key[0]) {
				return 0, false
			}
			var number uint64
			for _, b := range []byte(key[1 : 1+key[0]]) {
				number = number<<8 | uint64(b)
			}
			n := number / step
			return n, n > 0 && encode(n) == key
		},
	}
}

// SetClock replaces the clock before the Cluster is used.
func (c *Cluster) SetClock(now func() time.Time) { c.now = now }

// ForgetOutcomes simulates the collection of ordinary command results.
func (c *Cluster) ForgetOutcomes(_, _ string) { clear(c.outs) }
