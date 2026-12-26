package urdr

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/adminsvc"
	"github.com/mashiro/urdr/internal/emission"
	"github.com/mashiro/urdr/internal/engine"
)

// While releases run beside each other, a process has to know what the others know:
// one that refuses a command because of an event can say whether another one could
// decide it, and a check before a deployment sees who would refuse commands. So each
// process keeps a record in the Cell. No decision depends on these records.

// process is the record of this App in the Cell.
type process struct {
	id string
	// recording is held by the call that writes the record.
	recording chan struct{}
	// renewed is when the last successful call began, in Unix nanoseconds of the wall
	// clock, which goes on while the machine sleeps. It is zero without a record.
	renewed atomic.Int64
	// tried is set once a call may have written the record.
	tried atomic.Bool
	// missed is when a call failed last.
	missed atomic.Int64
	// running counts what renews the record all the time: calls of Run, and a Handler.
	running atomic.Int32
	// renewing is set while a command renews the record in the background.
	renewing atomic.Bool

	// turn lets one caller list the processes for all that wait. begun counts the
	// lists and ended those that are over. living has what the last one found.
	turn   chan struct{}
	begun  atomic.Uint64
	ended  atomic.Uint64
	living []*v.Process
	failed error
	// left is set if the caller of the last list gave up.
	left bool
}

// recordTimeout bounds one call, so that commands do not wait long for a connection that
// is gone.
const recordTimeout = 5 * time.Second

// recordAge is after what time a process no longer counts on its record.
const recordAge = emission.ProcessLifetime / 2

func (p *process) age() time.Duration {
	at := p.renewed.Load()
	if at == 0 {
		return emission.ProcessLifetime
	}
	// A clock that was set back says nothing about the age.
	if age := time.Duration(time.Now().UnixNano() - at); age >= 0 {
		return age
	}
	return emission.ProcessLifetime
}

// present sees to it that the Cell has a record of this process. Every commit calls
// it, so that no other process sees an event of one without a record. The commit goes on
// if that fails, because nothing is decided by the records.
func (a *App) present(ctx context.Context) {
	p := &a.process
	switch age := p.age(); {
	case age >= recordAge:
		if since := time.Since(time.Unix(0, p.missed.Load())); since >= 0 && since < recordTimeout {
			return // The commits after a failure do not wait, too.
		}
		if err := a.recordProcess(ctx, recordAge); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "urdr: recording that this process runs", "err", err)
		}
	case age >= emission.ProcessRenewal && a.process.running.Load() == 0 && a.process.renewing.CompareAndSwap(false, true):
		ctx, done, ok := a.enter(context.Background()) // It is not the work of one command.
		if !ok {
			a.process.renewing.Store(false)
			return
		}
		go func() {
			defer done()
			defer a.process.renewing.Store(false)
			_ = a.recordProcess(ctx, emission.ProcessRenewal) // A later command tries again.
		}()
	}
}

// recordProcess writes the record unless it is younger than age by now. Callers that
// waited for a call which failed do not make another one.
func (a *App) recordProcess(ctx context.Context, age time.Duration) error {
	p, came := &a.process, time.Now().UnixNano()
	select {
	case p.recording <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-p.recording }()
	if p.age() < age || p.missed.Load() > came {
		return nil
	}
	caller := ctx
	ctx, cancel := context.WithTimeout(ctx, recordTimeout)
	defer cancel()
	now := time.Now().UnixNano()
	r := v.Process_builder{Id: p.id, Version: adminsvc.Version()}
	for _, declare := range a.emits {
		t := declare()
		known := v.KnownCases_builder{StreamType: t.GetStreamType()}
		for _, c := range t.GetCases() {
			known.Numbers = append(known.Numbers, c.GetNumber())
		}
		r.Knows = append(r.Knows, known.Build())
	}
	p.tried.Store(true)
	_, err := a.cell.RecordProcess(ctx, v.RecordProcessRequest_builder{SourceEpoch: a.cell.Epoch(), Process: r.Build()}.Build())
	if err == nil {
		p.renewed.Store(now)
	} else if caller.Err() == nil {
		p.missed.Store(time.Now().UnixNano())
	}
	return err
}

// stayPresent renews the record until ctx ends, and then removes it.
func (a *App) stayPresent(ctx context.Context) {
	a.process.running.Add(1)
	defer func() {
		if a.process.running.Add(-1) == 0 {
			a.removeProcess(ctx)
		}
	}()
	warned, tidied := false, false
	for {
		wait := emission.ProcessRenewal
		if err := a.recordProcess(ctx, emission.ProcessRenewal/2); err != nil && ctx.Err() == nil {
			if !warned {
				slog.WarnContext(ctx, "urdr: recording that this process runs", "err", err)
			}
			wait = time.Second
			if warned {
				wait = recordTimeout
			}
			warned = true
		} else {
			warned = false
			if !tidied {
				// The next process that starts tries again.
				tidy, cancel := context.WithTimeout(ctx, recordTimeout)
				_, _ = a.cell.ListProcesses(tidy, v.ListProcessesRequest_builder{Forget: true}.Build())
				cancel()
				tidied = true
			}
		}
		if !engine.Sleep(ctx, wait) {
			return
		}
	}
}

// attending keeps the record from the first request of h until Close. A server of the
// application can run without App.Run.
func (a *App) attending(h http.Handler) http.Handler {
	var once sync.Once
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() {
			if ctx, done, ok := a.enter(context.Background()); ok {
				go func() {
					defer done()
					a.stayPresent(ctx)
				}()
			}
		})
		h.ServeHTTP(w, r)
	})
}

// removeProcess removes the record of a process that stops, unless something renews it
// again. If that fails, the Cell forgets the process after emission.ProcessLifetime.
func (a *App) removeProcess(ctx context.Context) {
	p := &a.process
	if !p.tried.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	select {
	case p.recording <- struct{}{}:
	case <-ctx.Done():
		return
	}
	defer func() { <-p.recording }()
	if p.running.Load() > 0 {
		return
	}
	_, _ = a.cell.RecordProcess(ctx, v.RecordProcessRequest_builder{SourceEpoch: a.cell.Epoch(), Process: v.Process_builder{Id: p.id}.Build(), Stopped: true}.Build())
	p.renewed.Store(0)
	p.tried.Store(false)
}

// listProcesses returns the processes that were there at some moment after the call.
// Callers that wait for each other share one list, so that a process never sends more
// than one request at a time, however many commands it refuses.
func (a *App) listProcesses(ctx context.Context) ([]*v.Process, error) {
	p := &a.process
	begun, ended := p.begun.Load(), p.ended.Load()
	select {
	case p.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-p.turn }()
	switch {
	case p.left:
	case p.begun.Load() > begun:
		return p.living, p.failed // Another caller has begun it since.
	case p.ended.Load() > ended && p.failed != nil:
		return nil, p.failed // The next one would most likely fail, too.
	}
	p.begun.Add(1)
	caller := ctx
	ctx, cancel := context.WithTimeout(ctx, recordTimeout)
	defer cancel()
	out, err := a.cell.ListProcesses(ctx, &v.ListProcessesRequest{})
	p.living, p.failed, p.left = out.GetProcesses(), err, err != nil && caller.Err() != nil
	p.ended.Add(1)
	return p.living, p.failed
}

// knowsCase tells whether the process has the event in its proto. It is also true for
// one without the stream type, if other is set.
func knowsCase(p *v.Process, streamType string, number int32, other bool) bool {
	for _, k := range p.GetKnows() {
		if k.GetStreamType() == streamType {
			return slices.Contains(k.GetNumbers(), number)
		}
	}
	return other
}

// nobodyKnows tells whether no process that is there knows the event. It is false if
// that is unknown.
func (a *App) nobodyKnows(ctx context.Context, streamType string, number int32) bool {
	living, err := a.listProcesses(ctx)
	return err == nil && !slices.ContainsFunc(living, func(p *v.Process) bool { return knowsCase(p, streamType, number, false) })
}
