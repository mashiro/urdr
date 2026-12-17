package main

import (
	"encoding/binary"
	"errors"
)

const pageSize = 32

var gap = errors.New("missing or inconsistent event")

func (s space) lag(raw string, acknowledged uint64) (uint64, error) {
	if raw == "" && acknowledged == 0 {
		return 0, nil
	}
	if len(raw) != 8 {
		return 0, gap
	}
	n := decode(raw)
	if s.sparse {
		n = binary.LittleEndian.Uint64([]byte(raw))
	}
	if n < acknowledged {
		return 0, gap
	}
	return n - acknowledged, nil
}

// validateWindow requires a full suffix count when keys have no successor rule.
func (s space) validateWindow(lag uint64, rows int) error {
	if !s.sparse {
		lag = min(lag, pageSize)
	}
	if uint64(rows) != lag {
		return gap
	}
	return nil
}
