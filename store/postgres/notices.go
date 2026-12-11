package postgres

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/mashiro/urdr/coord"
)

func (s *Store) announce(notices ...coord.Notice) {
	if len(notices) == 0 {
		return
	}
	// 1. Instant in-process delivery.
	s.noticeMu.Lock()
	for _, ch := range s.noticeSubs {
		for _, n := range notices {
			select {
			case ch <- n:
			default:
			}
		}
	}
	s.noticeMu.Unlock()

	// 2. Coalesced off-goroutine delivery to external Signal (if configured).
	if s.signal == nil {
		return
	}
	s.pubMu.Lock()
	for _, n := range notices {
		s.pubPending[n] = struct{}{}
	}
	if !s.pubRunning {
		s.pubRunning = true
		go s.drainPublish()
	}
	s.pubMu.Unlock()
}

func (s *Store) drainPublish() {
	for {
		s.pubMu.Lock()
		if len(s.pubPending) == 0 {
			s.pubRunning = false
			s.pubMu.Unlock()
			return
		}
		batch := make([]coord.Notice, 0, len(s.pubPending))
		for n := range s.pubPending {
			batch = append(batch, n)
		}
		clear(s.pubPending)
		s.pubMu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = s.signal.Publish(ctx, batch...)
		cancel()
	}
}

// Listen announces NoticeListening, then delivers local commits immediately,
// external Signal notices when configured, and cross-process changes via a
// a bounded shard watermark poll.
func (s *Store) Listen(ctx context.Context, notify func(coord.Notice)) error {
	ch := make(chan coord.Notice, 32)
	s.noticeMu.Lock()
	s.noticeSeq++
	id := s.noticeSeq
	s.noticeSubs[id] = ch
	s.noticeMu.Unlock()
	defer func() {
		s.noticeMu.Lock()
		delete(s.noticeSubs, id)
		s.noticeMu.Unlock()
	}()

	var notifyMu sync.Mutex
	emit := func(n coord.Notice) {
		notifyMu.Lock()
		defer notifyMu.Unlock()
		notify(n)
	}

	// Capture baseline poll state before announcing NoticeListening so any
	// cross-process change committed afterwards is never missed on the first poll.
	initial, hasInitial := s.readPollState(ctx)

	// If an external Signal is configured, run it alongside DB polling.
	var wg sync.WaitGroup
	signalReady := make(chan struct{})
	var readyOnce sync.Once
	markReady := func() { readyOnce.Do(func() { close(signalReady) }) }

	if s.signal != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				_ = s.signal.Listen(ctx, func(n coord.Notice) {
					if n == coord.NoticeCommitted {
						return
					}
					if n == coord.NoticeListening {
						markReady()
					}
					if n == coord.NoticeEvents || n == coord.NoticeListening {
						// The heads the notice is about, before it is told.
						s.readPollState(ctx)
					}
					emit(n)
				})
				if ctx.Err() != nil {
					return
				}
				if !sleepJitter(ctx, 250*time.Millisecond) {
					return
				}
			}
		}()
		// Wait briefly for external signal, then proceed with DB polling anyway.
		select {
		case <-signalReady:
		case <-time.After(time.Second):
			emit(coord.NoticeListening)
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		}
	} else {
		emit(coord.NoticeListening)
	}

	// Poll durable progress independently of lossy wakeup notifications.
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.watchCrossProcess(ctx, initial, hasInitial, emit)
	}()

	// Local in-process delivery loop.
	for {
		select {
		case <-ctx.Done():
			wg.Wait()
			return ctx.Err()
		case n := <-ch:
			emit(n)
		}
	}
}

func (s *Store) watchCrossProcess(ctx context.Context, initial pollState, hasInitial bool, emit func(coord.Notice)) {
	interval := s.pollInterval
	if s.signal != nil {
		// External Signal handles low-latency cross-process notices; poll at 1s
		// as safety net for lost notices.
		interval = time.Second
	}
	s.pollLoop(ctx, interval, initial, hasInitial, emit)
}

// sawHeads keeps the shards' heads a read saw, each at its highest.
func (s *Store) sawHeads(heads []int64) {
	s.seenMu.Lock()
	defer s.seenMu.Unlock()
	if len(s.seen) != len(heads) {
		s.seen = make([]uint64, len(heads))
	}
	for shard, seq := range heads {
		s.seen[shard] = max(s.seen[shard], uint64(seq))
	}
}

// SeenHeads returns the shards' heads the store's Listen has seen: those of
// its poll, read before each notice of events that it or a Signal brings.
func (s *Store) SeenHeads() []uint64 {
	s.seenMu.Lock()
	defer s.seenMu.Unlock()
	return slices.Clone(s.seen)
}

type pollState struct {
	sumSeq       int64
	heads        []int64
	maxAdv       time.Time
	hasAdv       bool
	followerCnt  int64
	maxReq       int64
	pausedCnt    int64
	failureCnt   int64
	minSchedNext time.Time
	hasSchedNext bool
}

func (s *Store) readPollState(ctx context.Context) (pollState, bool) {
	pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var st pollState
	var maxAdv, minSched *time.Time
	err := s.pool.QueryRow(pctx, `
		SELECT
			COALESCE((SELECT array_agg(seq ORDER BY shard) FROM urdr_shards), '{}'),
			f.advanced,
			f.followers,
			COALESCE((SELECT MAX(id) FROM urdr_requests), 0),
			COALESCE((SELECT COUNT(*) FROM urdr_paused), 0),
			COALESCE((SELECT COUNT(*) FROM urdr_failures), 0),
			(SELECT MIN(next_at) FROM urdr_schedule)
		FROM (SELECT MAX(updated_at) AS advanced, COUNT(*) AS followers FROM urdr_followers) f`).
		Scan(&st.heads, &maxAdv, &st.followerCnt, &st.maxReq, &st.pausedCnt, &st.failureCnt, &minSched)
	if err != nil {
		return pollState{}, false
	}
	for _, seq := range st.heads {
		st.sumSeq += seq
	}
	s.sawHeads(st.heads)
	if maxAdv != nil {
		st.maxAdv = *maxAdv
		st.hasAdv = true
	}
	if minSched != nil {
		st.minSchedNext = *minSched
		st.hasSchedNext = true
	}
	return st, true
}

func (s *Store) pollLoop(ctx context.Context, interval time.Duration, last pollState, initialized bool, emit func(coord.Notice)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cur, ok := s.readPollState(ctx)
			if !ok {
				if errors.Is(ctx.Err(), context.Canceled) {
					return
				}
				continue
			}
			if !initialized {
				last = cur
				initialized = true
				continue
			}
			if cur.sumSeq != last.sumSeq {
				emit(coord.NoticeEvents)
			}
			if cur.hasAdv && (!last.hasAdv || cur.maxAdv.After(last.maxAdv)) {
				emit(coord.NoticeAdvanced)
			}
			resumed := false
			if cur.maxReq != last.maxReq {
				emit(coord.NoticeRequested)
				resumed = true
			}
			if cur.pausedCnt != last.pausedCnt || cur.failureCnt < last.failureCnt || cur.followerCnt < last.followerCnt {
				resumed = true
			}
			if resumed {
				emit(coord.NoticeResumed)
			}
			// The schedule's first command is all that is read of it, through
			// its index: what is due next is what the one that waits for it
			// has to know, and the schedule may be long.
			if cur.hasSchedNext != last.hasSchedNext ||
				(cur.hasSchedNext && !cur.minSchedNext.Equal(last.minSchedNext)) {
				emit(coord.NoticeScheduled)
			}
			last = cur
		}
	}
}
