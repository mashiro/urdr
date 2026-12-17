//go:build ownerfake

package main

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
)

func TestOwnerAckReads(t *testing.T) {
	g, db := fixture()
	g.generation = 0
	db.allowSnapshot = true
	if _, err := g.CommitDecision(t.Context(), decision("a", "once", 0, 1)); err != nil {
		t.Fatal(err)
	}
	p := takeBatch(t, g, "view", 1)
	laneKey, counter := string(g.key("lane", "view", 0)), string(g.key("counter", 0))
	var events []string
	db.observe = func(k string, wait bool) {
		name := map[string]string{laneKey: "lane", counter: "tail"}[k]
		if name == "" {
			return
		}
		if wait {
			name = "wait " + name
		}
		events = append(events, name)
	}
	checkAck(t, g, "view", p.GetGrantId(), 0)
	tx := db.attempts[len(db.attempts)-1]
	if !tx.Reads[laneKey] || tx.Reads[counter] || !slices.Equal(events, []string{"lane", "tail", "wait lane", "wait tail"}) {
		t.Fatalf("events %v, reads %v", events, tx.Reads)
	}
	db.observe = nil
	checkAck(t, g, "view", p.GetGrantId(), connect.CodeAborted)
}
