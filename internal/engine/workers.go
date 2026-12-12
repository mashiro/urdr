package engine

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/mashiro/urdr/store"
)

const workerRefresh = time.Second
const workerTTL = 5 * time.Second

// membership places leases; it never replaces their exclusion or SQL checks.
// A stopped group is withdrawn so a healthy rolling deployment can take over.
type membership struct {
	mu       sync.Mutex
	id       string
	groups   int
	owners   map[int]string
	disabled map[int]bool
	changed  chan struct{}
	refresh  chan struct{}
}

func newMembershipState(id string, groups int) *membership {
	return &membership{id: id, groups: groups, disabled: map[int]bool{}, changed: make(chan struct{}), refresh: make(chan struct{}, 1)}
}

func assignWorkers(scope string, groups int, members []store.Worker) map[int]string {
	owners := make(map[int]string, groups)
	if len(members) == 0 {
		return owners
	}
	capacity := (groups + len(members) - 1) / len(members)
	counts := map[string]int{}
	for g := range groups {
		// Rendezvous preference with a per-member cap prevents a new process
		// receiving no groups just because the group count is small.
		for pass := range 2 {
			var best [sha256.Size]byte
			for _, m := range members {
				if slices.Contains(m.Disabled, g) || (pass == 0 && counts[m.ID] >= capacity) {
					continue
				}
				score := sha256.Sum256([]byte(scope + "/" + strconv.Itoa(g) + "/" + m.ID))
				if owners[g] == "" || bytes.Compare(score[:], best[:]) > 0 {
					owners[g] = m.ID
					best = score
				}
			}
			if owners[g] != "" {
				counts[owners[g]]++
				break
			}
		}
	}

	return owners
}

func (m *membership) update(owners map[int]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if (m.owners == nil) == (owners == nil) && maps.Equal(m.owners, owners) {
		return
	}
	m.owners = owners
	close(m.changed)
	m.changed = make(chan struct{})
}

func (m *membership) allowed(group int) (bool, <-chan struct{}) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.owners == nil || m.owners[group] == m.id, m.changed
}

func (m *membership) claim(ctx context.Context, group int) (context.Context, context.CancelFunc, bool) {
	for ctx.Err() == nil {
		allowed, changed := m.allowed(group)
		if !allowed {
			select {
			case <-ctx.Done():
				return nil, nil, false
			case <-changed:
			}
			continue
		}
		owned, cancel := context.WithCancel(ctx)
		go func() {
			for {
				select {
				case <-owned.Done():
					return
				case <-changed:
				}
				var allowed bool
				allowed, changed = m.allowed(group)
				if !allowed {
					cancel()
					return
				}
			}
		}()
		return owned, cancel, true
	}
	return nil, nil, false
}

func (m *membership) disable(group int, disabled bool) {
	m.mu.Lock()
	old := m.disabled[group]
	if disabled {
		m.disabled[group] = true
	} else {
		delete(m.disabled, group)
	}
	m.mu.Unlock()
	if old != disabled {
		select {
		case m.refresh <- struct{}{}:
		default:
		}
	}
}

func (e *Engine) joinWorkers(ctx context.Context, scope string, groups int) (*membership, func()) {
	m := newMembershipState(rand.Text(), groups)
	scope += "/groups:" + strconv.Itoa(groups)
	heartbeat := func() {
		m.mu.Lock()
		w := store.Worker{ID: m.id}
		for g := range m.disabled {
			w.Disabled = append(w.Disabled, g)
		}
		m.mu.Unlock()
		slices.Sort(w.Disabled)
		hctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		members, err := e.Store.HeartbeatWorker(hctx, scope, w, workerTTL)
		cancel()
		if err != nil {
			// If membership is unavailable, let the existing leases arbitrate work.
			m.update(nil)
			return
		}
		m.update(assignWorkers(scope, groups, members))
	}
	heartbeat()
	hctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(workerRefresh)
		defer ticker.Stop()
		for {
			select {
			case <-hctx.Done():
				return
			case <-ticker.C:
				heartbeat()
			case <-m.refresh:
				heartbeat()
			}
		}
	}()
	return m, func() {
		cancel()
		<-done
		leave, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_, _ = e.Store.HeartbeatWorker(leave, scope, store.Worker{ID: m.id}, 0)
	}
}

// withGroupLease runs work until it yields or loses ownership. It returns
// the delay before the group should try again, after releasing both claims.
func (e *Engine) withGroupLease(ctx context.Context, members *membership, group int, name string, work func(context.Context) time.Duration) time.Duration {
	assigned, releaseAssignment, active := members.claim(ctx, group)
	if !active {
		return 0
	}
	lease, ok, err := e.Store.AcquireLease(assigned, name)
	if err != nil || !ok {
		releaseAssignment()
		if err != nil {
			return retryDelay
		}
		return 200 * time.Millisecond
	}

	owned, cancel := context.WithCancel(assigned)
	defer func() {
		cancel()
		releaseAssignment()
		_ = lease.Release(context.Background())
	}()
	go func() {
		select {
		case <-lease.Lost():
			cancel()
		case <-owned.Done():
		}
	}()
	return work(owned)
}
