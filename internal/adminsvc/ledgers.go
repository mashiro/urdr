package adminsvc

import (
	"context"
	"slices"
	"sync"
	"time"

	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/internal/cellstate"
)

// LedgerIdentity asks a ledger who it is.
type LedgerIdentity func(context.Context) (string, error)

// LedgerProbe asks the ledgers of one process. One on a filesystem that hangs
// ignores the context, so at most one question to each is open at a time.
type LedgerProbe struct {
	// Work returns the work ledger that this process uses for a group, or nil.
	Work func(reactor string) LedgerIdentity
	// Skips returns the ledger of Action skips or View omissions.
	Skips func(reactor string) LedgerIdentity

	mu   sync.Mutex
	open map[string]chan struct{}
}

const probeTimeout = 2 * time.Second

// state compares what answers with what the Cell requires.
func (p *LedgerProbe) state(ctx context.Context, name, required string, ask LedgerIdentity) v.LedgerStatus_State {
	if ask == nil {
		return v.LedgerStatus_STATE_REQUIRED
	}
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	id, err := p.ask(ctx, name, ask)
	switch {
	case err != nil:
		return v.LedgerStatus_STATE_UNAVAILABLE
	case id != required:
		return v.LedgerStatus_STATE_OTHER
	}
	return v.LedgerStatus_STATE_READY
}

func (p *LedgerProbe) ask(ctx context.Context, name string, ask LedgerIdentity) (id string, err error) {
	var done chan struct{}
	for done == nil {
		p.mu.Lock()
		other := p.open[name]
		if other == nil {
			if p.open == nil {
				p.open = map[string]chan struct{}{}
			}
			done = make(chan struct{})
			p.open[name] = done
		}
		p.mu.Unlock()
		if other != nil {
			select {
			case <-other:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
	}
	type answer struct {
		id  string
		err error
	}
	got := make(chan answer, 1)
	go func() {
		id, err := ask(ctx)
		got <- answer{id, err}
		p.mu.Lock()
		delete(p.open, name)
		p.mu.Unlock()
		close(done)
	}()
	select {
	case a := <-got:
		return a.id, a.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// timerRecorder is a Cell of ops.RecordTimers.
type timerRecorder interface {
	TimerLedger(context.Context) (string, error)
}

// Read returns the ledgers that the Cell requires for its timers and for the
// groups.
func (p *LedgerProbe) Read(ctx context.Context, c cellstate.Storage, reactors []string) ([]*v.LedgerStatus, error) {
	var out []*v.LedgerStatus
	timers, err := p.timers(ctx, c)
	if err != nil {
		return nil, err
	}
	if timers != nil {
		out = append(out, timers)
	}
	groups, err := cellstate.Contracts(ctx, c, reactors)
	if err != nil {
		return nil, err
	}
	for _, kind := range []v.LedgerStatus_Kind{v.LedgerStatus_KIND_WORK, v.LedgerStatus_KIND_SKIPS} {
		for i, g := range groups {
			id, probe := g.GetWorkLedger(), p.Work
			if kind == v.LedgerStatus_KIND_SKIPS {
				id, probe = g.GetSkipLedger(), p.Skips
			}
			if id == "" {
				continue
			}
			var ask LedgerIdentity
			if probe != nil {
				ask = probe(reactors[i])
			}
			state := p.state(ctx, kind.String()+"/"+reactors[i], id, ask)
			same := slices.IndexFunc(out, func(l *v.LedgerStatus) bool {
				return l.GetKind() == kind && l.GetId() == id && l.GetState() == state
			})
			if same < 0 {
				same = len(out)
				out = append(out, v.LedgerStatus_builder{Kind: kind, State: state, Id: id}.Build())
			}
			out[same].SetReactors(append(out[same].GetReactors(), reactors[i]))
		}
	}
	return out, nil
}

// timers reads the first and the last shard. Migrate marks them in order, and a
// recovery that drops the ledger changes all of them at once.
func (p *LedgerProbe) timers(ctx context.Context, c cellstate.Storage) (*v.LedgerStatus, error) {
	var first, last cellstate.TimerLedgerMark
	if _, err := cellstate.Get(ctx, c, 0, cellstate.TimerLedgerKey, &first); err != nil {
		return nil, err
	}
	if _, err := cellstate.Get(ctx, c, c.Shards()-1, cellstate.TimerLedgerKey, &last); err != nil {
		return nil, err
	}
	if first.Ledger == "" {
		return nil, nil
	}
	state := v.LedgerStatus_STATE_PARTIAL
	if last.Ledger == first.Ledger {
		var ask LedgerIdentity
		if r, ok := c.(timerRecorder); ok {
			ask = r.TimerLedger
		}
		state = p.state(ctx, "timers", first.Ledger, ask)
	}
	return v.LedgerStatus_builder{Kind: v.LedgerStatus_KIND_TIMERS, State: state, Id: first.Ledger}.Build(), nil
}
