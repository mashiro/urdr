package urdr

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
)

// stuckCell answers no call about processes until its caller gives up, or until open.
type stuckCell struct {
	Cell
	open chan struct{}
}

func (stuckCell) Epoch() string { return "epoch" }

func (c stuckCell) wait(ctx context.Context) error {
	select {
	case <-c.open:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c stuckCell) RecordProcess(ctx context.Context, _ *v.RecordProcessRequest) (*v.RecordProcessResponse, error) {
	return &v.RecordProcessResponse{}, c.wait(ctx)
}

func (c stuckCell) ListProcesses(ctx context.Context, _ *v.ListProcessesRequest) (*v.ListProcessesResponse, error) {
	return &v.ListProcessesResponse{}, c.wait(ctx)
}

// A command does not wait longer for the record of its process than its caller wants.
func TestARecordHoldsNoCommandUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &App{cell: stuckCell{open: make(chan struct{})}, process: process{id: "a", recording: make(chan struct{}, 1), turn: make(chan struct{}, 1)}}
		done := make(chan error, 1)
		go func() { done <- a.recordProcess(context.WithoutCancel(t.Context()), 0) }()
		synctest.Wait()
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		a.present(ctx)
		if waited := time.Since(start); waited != time.Second {
			t.Errorf("the command waited for %v", waited)
		}
		// Many commands that came before the end of the call wait no longer than it does.
		var wg sync.WaitGroup
		for range 10 {
			wg.Go(func() {
				a.present(t.Context())
				if _, err := a.listProcesses(t.Context()); err == nil {
					t.Error("a list without an answer")
				}
			})
		}
		wg.Wait()
		if waited := time.Since(start); waited != 2*recordTimeout {
			t.Errorf("the commands waited for %v", waited)
		}
		start = start.Add(recordTimeout)
		if err := <-done; err == nil || time.Since(start) != recordTimeout {
			t.Errorf("the record ended after %v: %v", time.Since(start), err)
		}
		// The next command waits for a call of its own, and the one after it does not.
		for _, want := range []time.Duration{recordTimeout, 0} {
			start := time.Now()
			a.present(t.Context())
			if waited := time.Since(start); waited != want {
				t.Errorf("the command waited for %v, want %v", waited, want)
			}
		}
	})
}

// A process that something renews again keeps its record.
func TestARecordStaysForTheNextRun(t *testing.T) {
	c := stuckCell{open: make(chan struct{})}
	close(c.open)
	a := &App{cell: c, process: process{id: "a", recording: make(chan struct{}, 1)}}
	a.present(t.Context())
	a.process.renewed.Store(1) // As if the answer of a later call was lost.
	a.process.running.Store(1)
	if a.removeProcess(t.Context()); !a.process.tried.Load() {
		t.Error("the record is gone")
	}
	a.process.running.Store(0)
	if a.removeProcess(t.Context()); a.process.tried.Load() {
		t.Error("the record of a process that stopped is there")
	}
}

// Callers share a list. One that gives up does not end the wait of the others.
func TestASharedListOutlivesItsCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := stuckCell{open: make(chan struct{})}
		a := &App{cell: c, process: process{turn: make(chan struct{}, 1)}}
		first, leave := context.WithCancel(t.Context())
		go func() { _, _ = a.listProcesses(first) }()
		synctest.Wait()
		second := make(chan error, 1)
		go func() {
			_, err := a.listProcesses(t.Context())
			second <- err
		}()
		synctest.Wait()
		leave()
		synctest.Wait()
		close(c.open)
		if err := <-second; err != nil {
			t.Error(err)
		}
	})
}
