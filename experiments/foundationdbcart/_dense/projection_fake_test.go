//go:build ownerfake

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"google.golang.org/protobuf/proto"
)

var errPredecessor = errors.New("missing or conflicting predecessor")

// projectionFile models one application writer shared by both cell consumers.
type projectionFile struct {
	mu            sync.Mutex
	persistPrefix bool
	path          string
}

type projectionState struct {
	Receipts map[string][]byte
	// The effect is an ordered list of positions. Its length is the stream version.
	Effects map[string][]string
}

func (f *projectionFile) read() (map[string]projectionState, error) {
	state := map[string]projectionState{}
	data, err := os.ReadFile(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return state, nil
	}
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(data, &state)
	return state, err
}

func (f *projectionFile) deliver(ctx context.Context, g *gateway, name string, p *v.PullResponse) error {
	if err := f.apply(g, name, p); err != nil {
		return err
	}
	_, err := g.Ack(ctx, v.AckRequest_builder{Subscriber: name, GrantId: p.GetGrantId()}.Build())
	return err
}

func (f *projectionFile) apply(g *gateway, name string, p *v.PullResponse) error {
	// Only inspect the range of a trusted Pull response. Ack owns lease validation.
	var ticket grant
	records := p.GetRecords()
	if json.Unmarshal([]byte(p.GetGrantId()), &ticket) != nil || ticket.Source != g.source || ticket.Subscriber != name || ticket.Shard < 0 || ticket.Shard >= g.shards || ticket.End <= ticket.After || ticket.End-ticket.After != uint64(len(records)) {
		return invalid()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	state, err := f.read()
	if err != nil {
		return err
	}
	s, ok := state[name]
	if !ok {
		s = projectionState{Receipts: map[string][]byte{}, Effects: map[string][]string{}}
	}
	initial := len(s.Receipts)
	var blocked error
	for i, r := range records {
		pos, id := r.GetPosition(), r.GetStreamId()
		if pos != g.position(ticket.Shard, ticket.After+uint64(i)+1) {
			return gap()
		}
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(r)
		if err != nil {
			return err
		}
		if prev, seen := s.Receipts[pos]; seen {
			if !bytes.Equal(prev, raw) {
				return gap()
			}
			continue
		}
		next := uint64(len(s.Effects[id])) + 1
		if r.GetVersion() != next {
			// A forward gap may block another lane that needs this prefix.
			// Return the gap even after saving so deliver never Acks it.
			if !f.persistPrefix || r.GetVersion() < next || len(s.Receipts) == initial {
				return errPredecessor
			}
			blocked = errPredecessor
			break
		}
		s.Receipts[pos] = raw
		s.Effects[id] = append(s.Effects[id], pos)
	}
	state[name] = s
	if err := f.replace(encode(state)); err != nil {
		return err
	}
	return blocked
}

func (f *projectionFile) replace(data []byte) error {
	dir := filepath.Dir(f.path)
	tmp, err := os.CreateTemp(dir, "projection-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(data)
	if err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), f.path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
