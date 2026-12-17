package main

import (
	"strings"

	"github.com/mashiro/urdr"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"github.com/mashiro/urdr/store"
)

// cartWriter pins all RPCs of a command to the gateway for its log shard.
func cartWriter(endpoints string) func(string) *urdr.Command[cart, *load.AddItemRequest] {
	hosts := strings.Split(endpoints, ",")
	writers := make([]*urdr.Command[cart, *load.AddItemRequest], len(hosts))
	for i, host := range hosts {
		writers[i] = command(host)
	}
	return func(id string) *urdr.Command[cart, *load.AddItemRequest] {
		shard := store.Shard(store.StreamRef{Type: "cart", ID: id}, store.DefaultShards)
		return writers[int(shard)%len(writers)]
	}
}
