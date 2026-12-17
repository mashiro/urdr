//go:build densesystem

package main

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"testing"
)

func TestHybridCohorts(t *testing.T) {
	var c priorVersions
	for _, p := range [][3]uint64{
		{8, 0, 6}, {8, 0, 6}, {8, 0, 6},
		{8, 1, 6}, {8, 1, 6}, {8, 1, 7},
		{9, 0, 7},
		{10, 0, 5}, {10, 0, 7}, {10, 0, 8},
	} {
		c.add(packetID{p[0], uint16(p[1])}, p[2])
	}
	if got := c.totals(); got != [4]int{4, 10, 4, 6} {
		t.Fatal(got)
	}
}

// packetID includes the batch order to distinguish commits at one database version.
type packetID struct {
	version uint64
	order   uint16
}
type previous struct {
	latest        uint64
	members, same int
}
type priorVersions map[packetID]previous

func (c *priorVersions) add(id packetID, prior uint64) {
	if *c == nil {
		*c = make(priorVersions)
	}
	p := (*c)[id]
	p.members++
	if prior > p.latest {
		p.latest = prior
		p.same = 0
	}
	if prior == p.latest {
		p.same++
	}
	(*c)[id] = p
}

// totals counts packets, members, members in uniform packets and
// members at the newest preceding version of their packet.
func (c priorVersions) totals() [4]int {
	n := [4]int{len(c)}
	for _, p := range c {
		n[1] += p.members
		if p.same == p.members {
			n[2] += p.members
		}
		n[3] += p.same
	}
	return n
}

// reportCohorts uses only completed AddItem responses. It runs after
// delivery and verification, with no extra reads from either database.
func (g *gateway) reportCohorts(t *testing.T, tokens []string, fresh, streams int) {
	t.Helper()
	var c priorVersions
	prior := make([]uint64, streams)
	for i, token := range tokens {
		if i >= streams && i < fresh {
			continue
		}
		cart := i
		if i >= fresh {
			cart, _ = hybridAppend(i-fresh, streams)
		}
		s, err := g.stamp(g.shard(strconv.Itoa(cart)), token)
		if err != nil {
			t.Fatal(i, err)
		}
		v := binary.BigEndian.Uint64(s.TransactionVersion[:8])
		if i >= fresh {
			c.add(packetID{v, binary.BigEndian.Uint16(s.TransactionVersion[8:])}, prior[cart])
		}
		prior[cart] = v
	}
	n := c.totals()
	if n[1] != len(tokens)-fresh {
		t.Fatal(n)
	}
	fmt.Println("COHORT", t.Name(), n[0], n[1], n[2], n[3])
}
