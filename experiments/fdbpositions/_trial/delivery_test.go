package main

import (
	"encoding/binary"
	"testing"
)

func TestTailAndCheckpoints(t *testing.T) {
	for _, sparse := range []bool{false, true} {
		s := space{"trial/", sparse}
		total := number(65)
		if sparse {
			total = string(binary.LittleEndian.AppendUint64(nil, 65))
		}
		if n, err := s.lag(total, 33); err != nil || n != 32 {
			t.Fatal(n, err)
		}
		for _, bad := range []string{"", "bad", number(0)} {
			if _, err := s.lag(bad, 33); err == nil {
				t.Fatal("accepted invalid tail")
			}
		}
		if err := s.validateWindow(65, 32); (err != nil) != sparse {
			t.Fatal(sparse, err)
		}
		if err := s.validateWindow(65, 65); (err == nil) != sparse {
			t.Fatal(sparse, err)
		}
		if s.validateWindow(3, 2) == nil || s.validateWindow(3, 4) == nil {
			t.Fatal("missing or surplus event")
		}
	}
}
