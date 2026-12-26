package emission

import (
	"context"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// The records of processes are state entries of shard 0, apart from the contract. A
// process that renews its own is in nobody's way.

const (
	processPrefix = "process/"
	// ProcessRenewal is how often a process renews its record, and ProcessLifetime how
	// long the Cell keeps one that does not.
	ProcessRenewal  = 15 * time.Second
	ProcessLifetime = time.Minute
)

// processes returns the processes that are there. gone are the records of the others and
// those that nobody can read.
func (s *Service) processes(ctx context.Context) (living []*v.Process, gone []*v.StateEntry, err error) {
	const page = 256
	err = s.store.Update(ctx, func(tx Tx) error {
		living, gone = nil, nil
		now, err := tx.Now()
		if err != nil {
			return err
		}
		for after := ""; ; {
			entries, err := tx.State(0, processPrefix, after, page)
			if err != nil {
				return err
			}
			for _, e := range entries {
				p := new(v.Process)
				if proto.Unmarshal(e.GetValue(), p) == nil && now.Sub(p.GetSeenAt().AsTime()) < ProcessLifetime {
					living = append(living, p)
				} else {
					gone = append(gone, e)
				}
				after = e.GetKey()
			}
			if len(entries) < page {
				return nil
			}
		}
	})
	return living, gone, err
}

// RecordProcess keeps or removes the record of a process.
func (s *Service) RecordProcess(ctx context.Context, r *v.RecordProcessRequest) (*v.RecordProcessResponse, error) {
	if err := s.checkEpoch(r.GetSourceEpoch()); err != nil {
		return nil, err
	}
	id := r.GetProcess().GetId()
	if id == "" || len(id) > 64 || strings.ContainsAny(id, "/%\x00") {
		return nil, invalid("a process needs an ID of up to 64 bytes")
	}
	err := s.store.Update(ctx, func(tx Tx) error {
		change := v.StateChange_builder{Key: processPrefix + id, Delete: r.GetStopped(), IfVersion: -1}
		if !r.GetStopped() {
			now, err := tx.Now()
			if err != nil {
				return err
			}
			p := proto.CloneOf(r.GetProcess())
			p.SetSeenAt(timestamppb.New(now))
			if change.Value, err = proto.Marshal(p); err != nil {
				return err
			}
		}
		return tx.Change(0, change.Build())
	})
	if err != nil {
		return nil, err
	}
	return new(v.RecordProcessResponse), nil
}

// ListProcesses returns the processes that are there. On request it also removes the
// records of those that crashed, each by itself, so that it is in nobody's way. One that
// writes its record again meanwhile keeps it.
func (s *Service) ListProcesses(ctx context.Context, r *v.ListProcessesRequest) (*v.ListProcessesResponse, error) {
	living, gone, err := s.processes(ctx)
	if err != nil {
		return nil, err
	}
	if r.GetForget() {
		for _, e := range gone {
			if err := s.store.Update(ctx, func(tx Tx) error { return tx.Forget(0, e) }); err != nil {
				return nil, err
			}
		}
	}
	return v.ListProcessesResponse_builder{Processes: living}.Build(), nil
}
