//go:build denseprofile

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mashiro/urdr"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
)

type subscription struct {
	Calls, Pairs, Bytes                                                                int
	Full, Hits, FullHits                                                               int
	SwitchUS                                                                           []int64
	Phases                                                                             []deliveryPhase
	Scans, Fallbacks, Cold                                                             int
	ColdHalf                                                                           [2]int
	ColdMaxUS                                                                          int64
	Gets, Checked, Pulls, Empty, Delivered, Acks, Acked, Behind, AckInWindow, Failures int
	LagUS, PullUS, AckUS                                                               [2]int64
	lag, pull, ack                                                                     []int64
	pending                                                                            map[string][]*v.ClusterRecord
}
type profileGateway struct {
	*gateway
	events   *events
	timeline *timeline
	mu       sync.Mutex
	mid, end time.Time
	mixed    bool
	phaseOf  map[string]int
	names    map[string]*subscription
}

func (p *profileGateway) Pull(ctx context.Context, r *v.PullRequest) (*v.PullResponse, error) {
	start := time.Now()
	res, err := p.gateway.Pull(ctx, r)
	if p.events != nil && err == nil {
		end := time.Now().UnixNano()
		for _, rec := range res.GetRecords() {
			p.events.add(rec.GetStreamId(), "pull", r.GetSubscriber(), rec.GetPosition(), rec.GetRecordedMicros(), start.UnixNano(), end)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.names[r.GetSubscriber()]
	if err != nil {
		if ctx.Err() == nil {
			s.Failures++
		}
		return nil, err
	}
	s.Pulls++
	s.pull = append(s.pull, time.Since(start).Microseconds())
	if res.GetGrantId() == "" {
		s.Empty++
	} else {
		s.Delivered += len(res.GetRecords())
		s.pending[res.GetGrantId()] = res.GetRecords()
	}
	return res, nil
}
func (p *profileGateway) Ack(ctx context.Context, r *v.AckRequest) (*v.AckResponse, error) {
	start := time.Now()
	res, err := p.gateway.Ack(ctx, r)
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.names[r.GetSubscriber()]
	if err != nil {
		s.Failures++
		return nil, err
	}
	s.Acks++
	s.ack = append(s.ack, now.Sub(start).Microseconds())
	for _, rec := range s.pending[r.GetGrantId()] {
		if p.events != nil {
			p.events.add(rec.GetStreamId(), "ack", r.GetSubscriber(), rec.GetPosition(), start.UnixNano(), now.UnixNano())
		}
		lag := now.UnixMicro() - rec.GetRecordedMicros()
		if p.timeline != nil {
			p.timeline.record(now, "ack"+r.GetSubscriber()[len(r.GetSubscriber())-1:], lag)
		}
		s.lag = append(s.lag, lag)
		if p.phaseOf != nil {
			d := &s.Phases[p.phaseOf[rec.GetStreamId()]]
			d.lag = append(d.lag, lag)
		}
		if p.mixed && p.shard(rec.GetStreamId()) == 63 {
			s.Cold++
			s.ColdMaxUS = max(s.ColdMaxUS, lag)
			if now.Before(p.mid) {
				s.ColdHalf[0]++
			} else if now.Before(p.end) {
				s.ColdHalf[1]++
			}
		}
		s.Acked++
		if now.Before(p.end) {
			s.AckInWindow++
		}
	}
	delete(s.pending, r.GetGrantId())
	return res, nil
}
func tails(us []int64) [2]int64 { return [2]int64{percentile(us, 95), percentile(us, 99)} }

type arm struct {
	Phases  []writePhase
	Widths  [maxBatchWidth + 1]int
	QueueUS [2]int64

	ID                                                                                      string
	Rate, Slots, SkippedLate, SkippedBusy, OK, InWindow, Errors, Attempts, Conflicts, Other int
	StartUS, ExecuteUS, ScheduledUS                                                         [2]int64
	EndMS, DrainMS                                                                          int64
	Names                                                                                   map[string]*subscription
}

func TestProfile(t *testing.T) {
	if os.Getenv("PROFILE") == "" {
		t.Skip()
	}
	seconds := 8
	if strings.HasSuffix(os.Getenv("PROFILE"), "smoke") {
		seconds = 1
	}
	rates := []int{32, 512}
	compareWidths := os.Getenv("PROFILE") == "width"
	if compareWidths {
		rates = []int{512}
	}
	for _, rate := range rates {
		labels := []string{"U1", "H1", "H2", "U2", "U2", "H2", "H1", "U1"}
		pull := strings.HasPrefix(os.Getenv("PROFILE"), "pull")
		adaptive := strings.HasPrefix(os.Getenv("PROFILE"), "adaptive")
		if adaptive {
			labels = adaptiveLabels(rate)
		} else if pull {
			labels = []string{"UF1", "UW1", "HF1", "HW1", "HF2", "HW2", "UF2", "UW2"}
			for i := len(labels) - 1; i >= 0; i-- {
				labels = append(labels, labels[i])
			}
			if rate == 512 {
				labels = append(labels, "MF2", "MW2", "MW2", "MF2")
			}
		} else if compareWidths || strings.HasPrefix(os.Getenv("PROFILE"), "batch") {
			modes := []string{"UD", "UB", "HD", "HB", "HB", "HD", "UB", "UD"}
			if compareWidths {
				modes = []string{"UD", "US", "UB", "HD", "HS", "HB", "HB", "HS", "HD", "UB", "US", "UD"}
			}
			labels = nil
			for _, count := range []string{"1", "2"} {
				for _, mode := range modes {
					labels = append(labels, mode+count)
				}
			}
		}
		for i, label := range labels {
			id := fmt.Sprintf("p%03d%d%s", rate, i, label)
			if adaptive {
				id = fmt.Sprintf("a%03d%02d%s", rate, i, label)
			} else if pull {
				id = fmt.Sprintf("w%03d%02d%s", rate, i, label)
			} else if len(label) == 3 {
				id = fmt.Sprintf("b%03d%02d%s", rate, i, label)
			}
			if !t.Run(id, func(t *testing.T) { runArm(t, id, rate, seconds, label) }) {
				return
			}
		}
	}
}

func runArm(t *testing.T, id string, rate, seconds int, label string) {
	ctx := t.Context()
	g, err := open(id, "cart", id, 64)
	if err != nil {
		t.Fatal(err)
	}
	db := profileReports(t)
	p := &profileGateway{gateway: g, names: map[string]*subscription{}}
	var spareMu sync.Mutex
	var spares []*spareSample
	mode := os.Getenv("WAKE_MODE")
	var wake *wakeTrial
	g.capSpare = mode == "2" || mode == "3"
	if os.Getenv("LANE_PROBE") == "1" || mode == "1" || g.capSpare {
		g.spare = func(s *spareSample) {
			spareMu.Lock()
			defer spareMu.Unlock()
			spares = append(spares, s)
			if wake != nil {
				wake.record(s)
			}
		}
	}
	layouts := sequence(label[0])
	slots := rate * seconds
	a := arm{ID: id, Rate: rate, Slots: slots * len(layouts), Names: p.names}
	seconds *= len(layouts)
	ids := profileIDs(g, a.Slots, label[0])
	if os.Getenv("EVENT_TRACE") == "1" && id == "a12801YF2" {
		p.events = newEvents(ids)
		g.traceAttempt = p.events.prepare
	}
	g.windowed = label[1] == 'W'
	g.adaptive = label[1] == 'A'
	if id[0] == 'a' {
		a.Phases = make([]writePhase, len(layouts))
		p.phaseOf = make(map[string]int, len(ids))
		for i, key := range ids {
			p.phaseOf[key] = i / slots
		}
	}
	p.mixed = label[0] == 'M'
	listener := handler(p)
	pairMode := os.Getenv("PAIR_MODE")
	if pairMode != "" {
		listener = p.pairHandler()
	}
	server := httptest.NewServer(listener)

	app := urdr.Connect(server.URL, nil)
	stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
	add := load.NewLoadServiceAddItemCommand(stream, cart.add)
	commands := []*urdr.Command[cart, *load.AddItemRequest]{add}
	names := int(label[len(label)-1] - '0')
	var queues []*batcher
	var waitMu sync.Mutex
	var waits []int64
	if id[0] == 'b' {
		names = 1
		gateways := []*gateway{g}
		if label[2] == '2' {
			second, e := open(id, "cart", id, 64)
			if e != nil {
				t.Fatal(e)
			}
			other := httptest.NewServer(handler(second))
			defer other.Close()
			commands = append(commands, command(other.URL))
			gateways = append(gateways, second)
		}
		if label[1] == 'B' || label[1] == 'S' {
			limit := maxBatchWidth
			if label[1] == 'S' {
				limit = 1
			}
			for _, gw := range gateways {
				q := newBatcher(gw, limit)
				gw.writes = q
				queues = append(queues, q)
				q.observe = func(jobs []*job) {
					now := time.Now()
					waitMu.Lock()
					defer waitMu.Unlock()
					a.Widths[len(jobs)]++
					for _, x := range jobs {
						waits = append(waits, now.Sub(x.queued).Microseconds())
					}
				}
			}
		}
	}
	apps := []*urdr.App{app}
	streams := []*urdr.Stream[cart, *load.CartEvent]{stream}
	switch os.Getenv("SUBSCRIBERS") {
	case "", "1":
	case "2":
		replica := urdr.Connect(server.URL, nil)
		apps = append(apps, replica)
		streams = append(streams, urdr.NewStream[cart, *load.CartEvent](replica, "cart"))
	default:
		t.Fatal("invalid subscriber count")
	}
	for n := 0; n < names; n++ {
		name := fmt.Sprintf("%s%d", id, n)
		p.names[name] = &subscription{Phases: make([]deliveryPhase, len(a.Phases)), pending: map[string][]*v.ClusterRecord{}}
		apply := func(ctx context.Context, b batch) error {
			var begin int64
			if p.events != nil {
				begin = time.Now().UnixNano()
			}
			dup, e := project(ctx, db, name, b)
			if p.events != nil && e == nil {
				end := time.Now().UnixNano()
				for _, d := range b {
					p.events.add(d.ID, "sql", name, d.Position, begin, end)
				}
			}
			if e != nil || dup != 0 {
				t.Error(name, dup, e)
			}
			return e
		}
		for i, replica := range apps {
			urdr.ObserveBatch(urdr.NewReactor(replica, name), streams[i], apply)
		}
	}
	var attempts, conflicts, other, pullConflicts atomic.Int64
	fdb.Profile = func(out any, e error) {
		switch out.(type) {
		case *v.PullResponse, pairResult:
			if code, ok := e.(fdb.Error); ok && code.Code == 1020 {
				pullConflicts.Add(1)
			}
		case *v.CommitDecisionResponse, *groupResults:
			if p.events != nil {
				p.events.commit(out, e)
			}
			attempts.Add(1)
			if code, ok := e.(fdb.Error); ok && code.Code == 1020 {
				conflicts.Add(1)
				if p.timeline != nil {
					p.timeline.record(time.Now(), "conflict", 1)
				}
			} else if e != nil {
				other.Add(1)
			} else if p.timeline != nil {
				p.timeline.record(time.Now(), "commit", 1)
			}
		}
	}
	var start time.Time
	var probeMu sync.Mutex
	g.observed = func(name string, windowed, hit, changed bool) {
		probeMu.Lock()
		defer probeMu.Unlock()
		s := p.names[name]
		if hit {
			s.Hits++
			if !windowed {
				s.FullHits++
			}
		}
		if changed {
			s.SwitchUS = append(s.SwitchUS, time.Since(start).Microseconds())
		}
	}
	probe = func(name string, first, gets int) {
		probeMu.Lock()
		defer probeMu.Unlock()
		s := p.names[name]
		if gets == 0 {
			s.Checked++
		} else {
			s.Gets += gets
			if first > 0 {
				s.Fallbacks++
			} else {
				s.Scans++
				if gets == 128 {
					s.Full++
				}
			}
		}
	}
	defer func() { server.Close(); probe = nil; fdb.Profile = nil }()
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	var worker, wg sync.WaitGroup

	sem := make(chan struct{}, 64)
	tokens := map[string]string{}
	var mu sync.Mutex
	var starts, execs, total []int64
	period := time.Second / time.Duration(rate)
	resources(t, id, "before")
	if os.Getenv("DD_WARM_AT") != "" {
		fmt.Println("AGE", id, serverAge(t).Milliseconds(), time.Now().UnixMicro())
	}
	start = time.Now()
	end := start.Add(time.Duration(seconds) * time.Second)
	p.mid = start.Add(end.Sub(start) / 2)
	p.end = end
	var finish func()
	if os.Getenv("PROFILE") == "variance" || os.Getenv("PROFILE") == "history" {
		p.timeline = newTimeline(start)
		finish = p.timeline.monitor(t, id, sem)
		defer finish()
	}
	var polls *pollLog
	if mode != "" || p.events != nil && os.Getenv("SUBSCRIBERS") != "" {
		polls = &pollLog{}
	}
	if pairMode != "" {
		polls = &pollLog{}
		width := 1
		if pairMode == "2" {
			width = 2
		}
		worker.Go(func() { app.Run(newPairClient(run, server.URL, width, polls)) })
	} else if mode == "3" {
		if len(apps) != 1 {
			t.Fatal("wake requires one primary")
		}
		wake = newWake(run, polls)
		worker.Go(func() { app.Run(wake); wake.wait() })
	} else {
		startSubscribers(&worker, run, polls, apps...)
	}
	fmt.Println("START", id, start.UTC())
	for i, key := range ids {
		due := start.Add(time.Duration(i) * period)
		time.Sleep(time.Until(due))
		if time.Since(due) >= period {
			if p.events != nil {
				p.events.add(key, "late", due.UnixNano())
			}
			a.SkippedLate++
			p.timeline.record(due, "late", 1)
			if a.Phases != nil {
				a.Phases[i/slots].Late++
			}
			continue
		}
		select {
		case sem <- struct{}{}:
		default:
			if p.events != nil {
				p.events.add(key, "busy", due.UnixNano())
			}
			a.SkippedBusy++
			p.timeline.record(due, "busy", 1)
			if a.Phases != nil {
				a.Phases[i/slots].Busy++
			}
			continue
		}
		wg.Go(func() {
			defer func() { <-sem }()
			sent := time.Now()
			out, e := commands[(i+i/64)%len(commands)].Execute(ctx, item(key, "once", "sku"))
			done := time.Now()
			mu.Lock()
			defer mu.Unlock()
			p.timeline.record(sent, "start", sent.Sub(due).Microseconds())
			starts = append(starts, sent.Sub(due).Microseconds())
			if e != nil {
				if a.Errors == 0 {
					fmt.Println("ERROR", key, e)
				}
				a.Errors++
				return
			}
			if out.State != 2 || out.Version != 1 || out.Token == "" {
				t.Error(key, out)
			}
			p.timeline.record(done, "write", done.Sub(due).Microseconds())
			if p.events != nil {
				p.events.add(key, "write", due.UnixNano(), sent.UnixNano(), done.UnixNano(), out.Token, done.Sub(due).Nanoseconds())
			}
			tokens[key] = out.Token
			execs = append(execs, done.Sub(sent).Microseconds())
			total = append(total, done.Sub(due).Microseconds())
			if a.Phases != nil {
				part := &a.Phases[i/slots]
				part.writes = append(part.writes, done.Sub(due).Microseconds())
			}
			if done.Before(end) {
				a.InWindow++
			}
		})
	}
	time.Sleep(time.Until(end))
	wg.Wait()
	a.EndMS = time.Since(start).Milliseconds()
	a.OK = len(tokens)
	if a.OK+a.Errors+a.SkippedBusy+a.SkippedLate != a.Slots || a.OK == 0 {
		t.Fatal(a)
	}
	for first := true; ; first = false {
		p.mu.Lock()
		ready := true
		for _, s := range p.names {
			if first {
				s.Behind = a.OK - s.Acked
			}
			if s.Acked < a.OK {
				ready = false
			}
		}
		p.mu.Unlock()
		if ready {
			break
		}
		if time.Since(end) > 45*time.Second {
			t.Fatal("drain timeout", a)
		}
		time.Sleep(2 * time.Millisecond)
	}
	a.DrainMS = time.Since(end).Milliseconds()
	if pairMode != "" && p.events != nil {
		fmt.Println("PAIR_IDLE", time.Now().UnixNano())
		time.Sleep(2 * time.Second)
		fmt.Println("PAIR_END", time.Now().UnixNano())
	}
	cancel()
	worker.Wait()
	if finish != nil {
		finish()
	}
	resources(t, id, "after")
	fmt.Println("END", id, time.Now().UTC())
	beforeReplay := attempts.Load()
	if len(label) == 3 {
		for i, key := range ids {
			token, ok := tokens[key]
			if !ok {
				continue
			}
			sem <- struct{}{}
			wg.Go(func() {
				defer func() { <-sem }()
				out, e := commands[(i+i/64+1)%len(commands)].Execute(ctx, item(key, "once", "sku"))
				if e != nil || out.Token != token || out.State != 2 || out.Version != 1 {
					t.Error(key, out, e)
				}
			})
		}
		wg.Wait()
		fmt.Println("REPLAY", id, len(tokens))
	}
	server.Close() // Join any canceled Pull before reading subscriber statistics.
	if attempts.Load() != beforeReplay {
		t.Fatal("replay attempted another commit")
	}
	for _, q := range queues {
		q.close()
	}
	a.QueueUS = tails(waits)
	if mode != "" || pairMode != "" {
		fmt.Println("PULL_CONFLICTS", id, pullConflicts.Load())
		if wake != nil {
			fmt.Println("WAKE", id, wake.started, wake.busy, wake.failed, string(encode(wake.launches)))
			if wake.failed != 0 {
				t.Error("helper failure")
			}
		}
	}
	a.Attempts = int(attempts.Load())
	a.Conflicts = int(conflicts.Load())
	a.Other = int(other.Load())
	a.StartUS, a.ExecuteUS, a.ScheduledUS = tails(starts), tails(execs), tails(total)
	for i := range a.Phases {
		part := &a.Phases[i]
		part.OK = len(part.writes)
		part.WriteUS = tails(part.writes)
	}
	cold := 0
	if p.mixed {
		for key := range tokens {
			if g.shard(key) == 63 {
				cold++
			}
		}
	}
	for _, s := range p.names {
		if s.Cold != cold || p.mixed && (s.ColdHalf[0] == 0 || s.ColdHalf[1] == 0) {
			t.Error("cold lane", cold, s.Cold, s.ColdHalf)
		}
		for i := range s.Phases {
			part := &s.Phases[i]
			part.Acked = len(part.lag)
			part.LagUS = tails(part.lag)
		}
		expected := 16*s.Scans + 112*(s.Full+s.Fallbacks)
		s.LagUS, s.PullUS, s.AckUS = tails(s.lag), tails(s.pull), tails(s.ack)
		if s.Acked != a.OK || s.Delivered != a.OK || s.Failures != 0 || s.Pulls-s.Empty+s.Pairs != s.Acks || s.Scans < s.Pulls || s.Gets != expected {
			t.Error(s.Acked, s.Delivered, s.Failures, s.Gets)
		}
	}

	data, _ := json.Marshal(a)
	fmt.Println("ARM", string(data))
	reconcile(t, g, db, tokens, p.names)
	if p.events != nil {
		p.events.dump(t)
		if g.spare != nil {
			fmt.Println("SPARES", string(encode(spares)))
		}
		if polls != nil {
			if len(polls.rows) == 0 {
				t.Fatal("missing client overlay")
			}
			fmt.Println("POLLS", string(encode(polls.rows)))
		}
	}
}

func resources(t *testing.T, id, stage string) {
	if os.Getenv("PROFILE") == "history" {
		census(t, id, stage)
	}
	t.Helper()
	for _, file := range []string{"cpu.stat", "memory.current", "memory.events", "io.stat"} {
		b, err := os.ReadFile("/sys/fs/cgroup/" + file)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Printf("RESOURCE %s %s %s %q\n", id, stage, file, b)
	}
}

func profileReports(t *testing.T) *pgxpool.Pool {
	t.Helper()
	db := reports(t)
	_, err := db.Exec(t.Context(), `CREATE TABLE IF NOT EXISTS receipts(
 projection text, position text, cart text, version bigint, payload bytea NOT NULL,
 PRIMARY KEY(projection,position), UNIQUE(projection,cart,version));
 CREATE TABLE IF NOT EXISTS totals(projection text PRIMARY KEY, units bigint NOT NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	return db
}
