package main

import "slices"

func schedule(name string, n int) []command {
	cs := make([]command, n)
	var candidate [64]uint32
	for i := range cs {
		j := byte(i % 64)
		if name == "shard" || name == "hot" {
			j = 0
		}
		if name != "hot" || i == 0 {
			for candidate[j]++; route(candidate[j]) != j; candidate[j]++ {
			}
		}
		width := 1
		if name == "batch" {
			width = 4
		}
		cs[i] = command{uint64(i + 1), slices.Repeat([]uint32{candidate[j]}, width)}
	}
	return cs
}

func validCommands(n int) bool {
	return n >= 64 && n <= 24576 && n%64 == 0
}
