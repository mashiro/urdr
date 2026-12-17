//go:build densesystem

package main

import (
	"encoding/binary"
	"errors"

	"github.com/mashiro/urdr/internal/loadcart"
)

// encodeCart stores an ephemeral snapshot for the joined App only.
// Zero distinguishes an uncreated cart from one with zero lines.
func encodeCart(c loadcart.State) ([]byte, error) {
	count := len(c.Lines)
	if c.Lines != nil {
		count++
	}
	data := make([]byte, 0, 8+len(c.Lines)*12)
	data = binary.LittleEndian.AppendUint32(data, uint32(c.Items))
	data = binary.AppendUvarint(data, uint64(count))
	for sku, qty := range c.Lines {
		data = binary.AppendUvarint(data, uint64(len(sku)))
		data = append(data, sku...)
		data = binary.LittleEndian.AppendUint32(data, uint32(qty))
	}
	return data, nil
}

var errCartSnapshot = errors.New("invalid local cart snapshot")

func decodeCart(data []byte) (loadcart.State, error) {
	var c loadcart.State
	if len(data) < 5 {
		return c, errCartSnapshot
	}
	c.Items = int32(binary.LittleEndian.Uint32(data))
	count, n := binary.Uvarint(data[4:])
	if n <= 0 {
		return c, errCartSnapshot
	}
	data = data[4+n:]
	if count > 0 {
		count--
		if count > uint64(len(data)/5) {
			return c, errCartSnapshot
		}
		c.Lines = make(map[string]int32, count)
	}
	for range count {
		size, n := binary.Uvarint(data)
		if n <= 0 || len(data)-n < 4 || size > uint64(len(data)-n-4) {
			return c, errCartSnapshot
		}
		end := n + int(size)
		sku := string(data[n:end])
		if _, exists := c.Lines[sku]; exists {
			return c, errCartSnapshot
		}
		c.Lines[sku] = int32(binary.LittleEndian.Uint32(data[end:]))
		data = data[end+4:]
	}
	if len(data) != 0 {
		return c, errCartSnapshot
	}
	return c, nil
}
