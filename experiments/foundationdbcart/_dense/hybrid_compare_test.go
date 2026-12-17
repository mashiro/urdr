//go:build densesystem

package main

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mashiro/urdr"
	"github.com/mashiro/urdr/experiments/foundationdbcart/_probe/optin"
	v "github.com/mashiro/urdr/gen/urdr/v1"
	"github.com/mashiro/urdr/gen/urdr/v1/urdrv1connect"
	load "github.com/mashiro/urdr/internal/gen/urdrtest/load/v1"
	"google.golang.org/protobuf/proto"
)

// TestHybridCompare compares storage layouts or concurrent delivery workers.
func TestHybridCompare(t *testing.T) {
	if os.Getenv("HYBRID_COMPARE") != "1" || os.Getenv("HYBRID_TRANSPORT") != "" {
		t.Skip()
	}
	for i, mode := range []string{"0", "1", "1", "0"} {
		t.Run(strconv.Itoa(i), func(t *testing.T) { compareLayout(t, mode, i, nil) })
	}
}

func compareLayout(t *testing.T, mode string, index int, connect func(urdrv1connect.ClusterServiceClient) *urdr.App) {
	parts, rate := cellSchedule(os.Getenv("HYBRID_PACE"), os.Getenv("HYBRID_CELL"))
	work := cellWork(parts)
	shards, copiers := 1, 1
	if os.Getenv("HYBRID_LANES") == "1" || os.Getenv("HYBRID_TRANSPORT") != "" {
		shards = work.shards
		if mode == "1" {
			copiers = work.shards
		}
		mode = "1"
		fmt.Println("LANES", t.Name(), shards, copiers)
	}
	t.Setenv("FDB_HYBRID", mode)
	t.Setenv("FDB_STAMPED", "1")
	t.Setenv("FDB_RANGE_AUDIT", "1")
	t.Setenv("FDB_HEAD_PROBE", "1")
	ctx := t.Context()
	bulk := os.Getenv("HYBRID_BULK") == "1"
	if bulk {
		t.Setenv("FDB_WIDE_PULL", "1")
	}
	t.Setenv("FDB_DECISION_INDEX", os.Getenv("HYBRID_DECISION_INDEX"))
	t.Setenv("FDB_SHORT_KEYS", os.Getenv("HYBRID_SHORT_KEYS"))
	t.Setenv("FDB_COMMAND_FIRST", os.Getenv("HYBRID_COMMAND_FIRST"))
	t.Setenv("FDB_SMALL_HEAD", os.Getenv("HYBRID_SMALL_HEAD"))
	shop := os.Getenv("HYBRID_CELL")
	if parts == 2 && shop == "" {
		shop = "0"
	}
	g, reader := shopPair(t, shards, shop)
	fmt.Println("SOURCE", t.Name(), g.source)
	fmt.Println("HEAD", t.Name(), g.blockEntries)
	fmt.Println("COMMAND_FIRST", t.Name(), g.commandFirst)
	fmt.Println("DECISION_INDEX", t.Name(), g.index != nil)
	fmt.Println("SHORT_KEYS", t.Name(), g.shortKeys, len(g.key("head", "0")))
	fmt.Println("OPAQUE", t.Name(), os.Getenv("HYBRID_OPAQUE") == "1")
	transport := os.Getenv("HYBRID_TRANSPORT")
	if (transport == "group" || transport == "split") && (index == 1 || index == 2) {
		reader.writes = newBatcher(reader, 32)
		reader.writes.split = transport == "split"
		var batches, commands atomic.Int64
		reader.writes.observe = func(jobs []*job) { batches.Add(1); commands.Add(int64(len(jobs))) }
		defer func() { reader.writes.close(); fmt.Println("BATCH", t.Name(), batches.Load(), commands.Load()) }()
	}
	db := systemDB(t)
	createReplica := newReplica
	if os.Getenv("HYBRID_COMPACT_SQL") == "1" {
		createReplica = newCompactReplica
	}
	replica := createReplica(t, g, db)
	var beginLSN string
	if os.Getenv("HYBRID_SQL_STATS") == "1" {
		if err := db.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&beginLSN); err != nil {
			t.Fatal(err)
		}
		fmt.Println("RELATION", t.Name(), replica.table())
	}
	replica.bulk = bulk
	if raw := os.Getenv("HYBRID_COPY_WRITERS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > copiers || !bulk {
			t.Fatal("invalid SQL writer count", raw)
		}
		replica.groupCopies(n)
		t.Cleanup(func() { fmt.Println("GROUP_COPY", t.Name(), n, replica.batches.Load(), replica.grants.Load()) })
	}

	cpu := os.Getenv("HYBRID_CPU") != ""
	if os.Getenv("TXN_PID") != "" || os.Getenv("HYBRID_CLUSTER") != "" {
		checkPlacement(t, "before")
	}
	var failedAttempts, replays int64
	var phases hybridWriteTimes
	var children []*childGateway
	var rpc *readCounts
	var execute func(int, int) (string, error)
	expectedEvent := func(i, after int) *v.DecidedEvent { return hybridDecision(i, after).GetEvents()[0] }
	if os.Getenv("HYBRID_APP") == "1" {
		if g.hybrid && os.Getenv("HYBRID_RECENT") == "1" {
			reader.tail = new(recentEvents)
			replica.tail = reader.tail
		}
		rpc = &readCounts{gateway: reader}
		if cpu {
			rpc.observeWrite = phases.record
		}
		if os.Getenv("HYBRID_JOINED") == "1" {
			writers := make([]func(int, int) (string, error), work.gateways)
			for i := range writers {
				var child *childGateway
				if host := os.Getenv("HYBRID_SERVICE"); host != "" {
					if len(writers) != 1 {
						t.Fatal("expected one remote service per shop")
					}
					child = remoteApp(t, host, reader)
					fmt.Println("REMOTE", t.Name(), host)
				} else {
					child = startAppChild(t, reader)
				}
				children = append(children, child)
				writers[i] = ingressWriter(ctx, ingressClient(t, child.url))
			}
			execute = func(id, version int) (string, error) { return writers[id%len(writers)](id, version) }
			fmt.Println("INGRESS", t.Name(), "joined")
		} else {
			var app *urdr.App
			if count := os.Getenv("HYBRID_GATEWAYS"); count == "1" || count == "2" {
				n, _ := strconv.Atoi(count)
				var hosts []string
				for range n {
					child := startGateway(t, reader)
					children = append(children, child)
					hosts = append(hosts, child.url)
				}
				endpoint, client := capacityClient(strings.Join(hosts, ","))
				if os.Getenv("HYBRID_VECTOR") == "1" {
					vector := newVector(endpoint, client)
					app = connect(vector)
					defer func() { fmt.Println("VECTOR", t.Name(), vector.calls.Load()) }()
				} else {
					app = urdr.Connect(endpoint, client)
				}
			} else if connect != nil {
				app = connect(rpc)
			} else {
				server := httptest.NewServer(handler(rpc))
				defer server.Close()
				app = urdr.Connect(capacityClient(server.URL))
			}
			stream := urdr.NewStream[cart, *load.CartEvent](app, "cart")
			if os.Getenv("HYBRID_FOLD") == "1" && index%2 == 1 {
				stream.SnapshotEvery(16, "local-cart-v1")
				fmt.Println("FOLD", t.Name(), 16)
			}
			setting := os.Getenv("HYBRID_PROPOSE")
			propose := setting == "all" || setting == "1" && g.hybrid
			if propose {
				stream.SnapshotEvery(1, "local-cart-v1")
				fmt.Println("PROPOSE", t.Name())
			}
			cmd := load.NewLoadServiceAddItemCommand(stream, cart.add)
			commandCtx := ctx
			if propose {
				commandCtx = context.WithValue(ctx, optin.Add{}, cmd)
			}
			execute = func(cartID, version int) (string, error) {
				out, err := cmd.Execute(commandCtx, item(strconv.Itoa(cartID), strconv.Itoa(version), "sku"))
				if err != nil {
					return "", err
				}
				if out.State != cart(2*(version+1)) || out.Version != uint64(version+1) || out.Token == "" {
					return "", fmt.Errorf("wrong cart state for %d at %d", cartID, version)
				}
				return out.Token, nil
			}
			if os.Getenv("HYBRID_INGRESS") == "1" {
				if !propose {
					t.Fatal("ingress requires proposals")
				}
				execute = ingressWriter(ctx, hybridIngress(t, app, cmd))
				fmt.Println("INGRESS", t.Name(), "Connect")
			}
		}
		skus := []string{"sku"}
		if os.Getenv("HYBRID_ROTATE") == "1" {
			skus = lineSKUs[:]
		}
		fmt.Println("MODEL", t.Name(), os.Getenv("HYBRID_LINES") == "1", len(skus), os.Getenv("HYBRID_BINARY") == "1")
		events := make([]*v.DecidedEvent, len(skus))
		for i, sku := range skus {
			data, err := proto.Marshal(load.ItemAdded_builder{Sku: sku, Quantity: 2}.CartEvent())
			if err != nil {
				t.Fatal(err)
			}
			events[i] = v.DecidedEvent_builder{EventCase: "item_added", Data: data}.Build()
		}
		expectedEvent = func(_ int, after int) *v.DecidedEvent { return events[after%len(events)] }
	}

	syncTrial(t, "ready")
	if err := g.auditLog(); err != nil {
		t.Fatal(err)
	}
	modeWidth := os.Getenv("HYBRID_SWEEP")
	sweep := modeWidth == "1" || modeWidth == "hold" || modeWidth == "wide"
	fresh := work.creations
	long := os.Getenv("HYBRID_LONG") == "1"
	streams, updates, block := hybridShape(long, os.Getenv("HYBRID_DURATION"), os.Getenv("HYBRID_WORKING_SET") == "4096")
	if parts == 2 {
		if !long || modeWidth != "wide" || streams != 256 || len(children) != 1 || copiers != 2 {
			t.Fatal("requires joined wide trial")
		}
		streams, block = work.streams, work.block
	}
	fmt.Println("CARTS", t.Name(), streams, updates, block)
	total := fresh + streams*updates
	var delivered atomic.Int64
	var sampleMu sync.Mutex
	var samples []copySample
	var ends []time.Time
	if sweep {
		replica.observe = func(s copySample) { sampleMu.Lock(); samples = append(samples, s); sampleMu.Unlock() }
	}
	start := time.Now()
	assigned := os.Getenv("HYBRID_ASSIGNED") == "1"
	if assigned {
		if copiers != shards {
			t.Fatal("one copier per shard required")
		}
		fmt.Println("ASSIGNED", t.Name(), copiers)
	}
	var pending []*v.PullResponse
	if os.Getenv("HYBRID_ADVANCE") == "1" {
		if copiers != shards || !g.hybrid {
			t.Fatal("advance needs a hybrid copier per shard")
		}
		pending = make([]*v.PullResponse, copiers)
		fmt.Println("ADVANCE", t.Name(), copiers)
	}
	copied := startCopy(ctx, copiers, total, &delivered, func(ctx context.Context, i int) (int, error) {
		var next **v.PullResponse
		if pending != nil {
			next = &pending[i]
		}
		if !assigned {
			i = -1
		}
		return replica.copyFrom(ctx, i, next)
	})
	printStats := func(what string, n int, elapsed time.Duration, times []time.Duration) {
		t.Helper()
		if len(times) == 0 {
			t.Fatal(what)
		}
		slices.Sort(times)
		fmt.Printf("HYBRID %s %s %s %d %d %d %d %d %d\n", t.Name(), mode, what, n, elapsed.Microseconds(), len(times), times[(len(times)*95-1)/100].Microseconds(), times[(len(times)*99-1)/100].Microseconds(), times[len(times)-1].Microseconds())
	}
	tokens := make([]string, total)
	var offer arrivalPlan
	var completions, wall []int
	if rate > 0 {
		if execute == nil || !long || streams != work.streams {
			t.Fatal("invalid paced trial")
		}
		offer.rate = rate
		fmt.Println("OFFER", t.Name(), offer.rate)
	}
	write := func(phase string, offset, n, workers int) {
		var wg sync.WaitGroup
		times := make([]time.Duration, n)
		var scheduled []time.Duration
		var buckets []int
		if offer.rate > 0 && offset > 0 {
			scheduled = make([]time.Duration, n)
			buckets = make([]int, n)
		}
		var before [8]int64
		var ioStart [4]int64
		if cpu {
			before = hybridCPU(t, children)
			ioStart = hybridIO(t)
		}
		at := time.Now()
		for w := range workers {
			wg.Go(func() {
				for i := w; i < n; i += workers {
					cart, version := i, 0
					if offset > 0 {
						cart, version = hybridAppend(offset-fresh+i, streams)
					}
					if execute != nil {
						var due time.Time
						if scheduled != nil {
							due = offer.due(offset - fresh + i)
							time.Sleep(time.Until(due))
						}
						begin := time.Now()
						token, err := execute(cart, version)
						finished := time.Now()
						times[i] = finished.Sub(begin)
						if scheduled != nil {
							scheduled[i] = finished.Sub(due)
							buckets[i] = offer.second(finished)
						}
						if err != nil {
							t.Error(i, err)
							return
						}
						tokens[offset+i] = token
						continue
					}
					req := hybridDecision(cart, version)
					begin := time.Now()
					out, err := g.CommitDecision(ctx, req)
					times[i] = time.Since(begin)
					if err != nil || out.GetVersion() != uint64(version+1) || out.GetToken() == "" || out.GetReplayed() {
						t.Error(i, err)
						return
					}
					tokens[offset+i] = out.GetToken()
				}
			})
		}
		wg.Wait()
		if t.Failed() {
			t.FailNow()
		}
		end := time.Now()
		if cpu {
			after := hybridCPU(t, children)
			ioEnd := hybridIO(t)
			if os.Getenv("HYBRID_MEMORY") == "1" {
				reportMemory(t, phase)
			}
			for i := range ioEnd {
				ioEnd[i] -= ioStart[i]
			}
			if os.Getenv("HYBRID_CLUSTER") == "" {
				fmt.Println("DISK", t.Name(), phase, ioEnd[0], ioEnd[1], ioEnd[2], ioEnd[3])
			} else {
				after[1], after[6] = -1, -1
				before[1], before[6] = 0, 0
			}
			for i := range after {
				after[i] -= before[i]
			}
			totals := phases.take()
			for _, child := range children {
				part := child.take(t)
				for i := range part {
					totals[i] += part[i]
				}
			}
			failedAttempts += totals[7]
			replays += totals[5]
			if totals[5]+totals[6]+totals[7] > 0 {
				fmt.Println("RECOVERY", t.Name(), phase, totals[0], totals[5], totals[6], totals[7])
			}
			if !completeTimings(int64(n), totals[0], totals[5], totals[6], os.Getenv("HYBRID_OUTAGE") == "1") {
				t.Fatal("missing write timings", totals, n)
			}
			fmt.Println("CPU", t.Name(), phase, end.Sub(at).Microseconds(), after[0], after[1], after[2], after[3], after[4], after[5], totals[0], totals[1], totals[2]/1000, totals[3]/1000, totals[4]/1000, after[6], after[7])
		}
		ends = append(ends, end)
		elapsed := end.Sub(at)
		fmt.Println("LAG", t.Name(), phase, int64(offset+n)-delivered.Load())
		printStats(phase, n, elapsed, times)
		if scheduled != nil {
			// Keep command order until we recover the completion instants.
			for i, latency := range scheduled {
				at := offer.due(offset - fresh + i).Add(latency)
				k := int(offer.wallSecond(at) - offer.base.Unix())
				for k >= len(wall) {
					wall = append(wall, 0)
				}
				wall[k]++
			}
			printStats("scheduled", n, elapsed, scheduled)
			for _, sec := range buckets {
				for sec >= len(completions) {
					completions = append(completions, 0)
				}
				completions[sec]++
			}
		}
	}
	if os.Getenv("FDB_WHOLE_KEY") == "1" {
		checkHybridBloom(t)
	}
	write("create", 0, fresh, 16/parts)
	if offer.rate > 0 {
		offer.base = ends[len(ends)-1]
	}
	if long {
		for k := range (total - fresh) / block {
			if err := copyProgress(copied); err != nil {
				t.Fatalf("copy stopped before block %d after %d events: %v", k, delivered.Load(), err)
			}
			if k == 4 && os.Getenv("HYBRID_OUTAGE") == "1" {
				if err := os.Mkdir("/sync/freeze", 0700); err != nil {
					t.Fatal(err)
				}
			}
			workers := hybridWorkers(index, k, modeWidth) / parts
			fmt.Println("WRITERS", t.Name(), k, workers)
			write("append", fresh+k*block, block, workers)
		}
	} else {
		write("append", fresh, streams*updates, 16)
	}
	select {
	case r := <-copied:
		if offer.rate > 0 {
			n := 0
			elapsed := ends[len(ends)-1].Sub(offer.base)
			for second, count := range completions {
				n += count
				fmt.Println("COMPLETED", t.Name(), second, count, elapsed.Microseconds())
			}
			wallTotal := 0
			for i, count := range wall {
				wallTotal += count
				fmt.Println("WALL", t.Name(), offer.base.Unix()+int64(i), count)
			}
			if n != total-fresh || wallTotal != n {
				t.Fatal("missing appends", n)
			}
		}
		if r.err != nil || r.n != total {
			t.Fatal(r.n, r.err)
		}
		printStats("delivery", r.n, r.finished.Sub(start), r.times)
		if sweep {
			from := start
			acked := 0
			drained := r.finished
			if last := ends[len(ends)-1]; last.After(drained) {
				drained = last
			}
			for i, to := range append(ends, drained) {
				c := measureCopy(samples, from, to)
				fmt.Println("COPYTIME", t.Name(), i, to.Sub(from).Microseconds(), c.pull, c.save, c.ack, c.grants, c.rows)
				acked += c.rows
				from = to
			}
			if acked != total {
				t.Fatalf("accounted for %d of %d copied events", acked, total)
			}
		}
	case <-time.After(30 * time.Second):
		t.Fatal("drain timeout")
	}
	if os.Getenv("HYBRID_CELL_TRIAL") != "" {
		for k, end := range ends {
			fmt.Println("BOUNDARY", t.Name(), k, end.UnixMicro())
		}
		syncTrial(t, "drained")
	}
	if p, err := g.Pull(ctx, v.PullRequest_builder{Subscriber: replica.name}.Build()); err != nil || len(p.GetRecords()) != 0 {
		t.Fatal(p, err)
	}
	if os.Getenv("TXN_PID") != "" || os.Getenv("HYBRID_CLUSTER") != "" {
		checkPlacement(t, "after")
	}
	if len(children) > 0 {
		var all [3]int64
		for _, child := range children {
			part := child.finish(t)
			fmt.Println("GATEWAY", t.Name(), part[0], part[1], part[2])
			if part[2] == 0 {
				t.Fatal("unused gateway")
			}
			for i := range all {
				all[i] += part[i]
			}
		}
		if !completeCalls(all, int64(total), failedAttempts, replays, os.Getenv("HYBRID_OUTAGE") == "1") {
			t.Fatal("unexpected calls", all)
		}
		fmt.Println("RPC", t.Name(), all[0], all[1], all[2])
	} else if rpc != nil {
		fmt.Println("RPC", t.Name(), rpc.lookups.Load(), rpc.histories.Load(), rpc.commits.Load())
	}
	if reader.tail != nil {
		fmt.Println("RECENT", t.Name(), reader.tail.hits.Load())
	}
	if beginLSN != "" {
		var relation, indexBytes, wal int64
		if err := db.QueryRow(ctx, `SELECT pg_total_relation_size($1::text::regclass), pg_indexes_size($1::text::regclass),
 pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $2::text::pg_lsn)::bigint`, replica.table(), beginLSN).Scan(&relation, &indexBytes, &wal); err != nil {
			t.Fatal(err)
		}
		fmt.Println("SQL_BYTES", t.Name(), relation, indexBytes, wal)
	}
	var count int
	agg := time.Now()
	if err := db.QueryRow(ctx, "SELECT count(*) FROM "+replica.table()+" WHERE source=$1 AND kind=$2", replica.sourceKey(), expectedEvent(0, 0).GetEventCase()).Scan(&count); err != nil || count != total {
		t.Fatal(count, err)
	}
	fmt.Println("AGGREGATE", t.Name(), count, time.Since(agg).Microseconds())
	proof := time.Now()
	if err := replica.verifySQL(ctx, fresh, streams, tokens, expectedEvent); err != nil {
		t.Fatal(err)
	}
	fmt.Println("SQL_PROOF", t.Name(), count, time.Since(proof).Microseconds())
	verify := func(label string, limit int) {
		var times []time.Duration
		begin := time.Now()
		for i := range streams {
			id := strconv.Itoa(i)
			for after := 0; after <= updates; {
				at := time.Now()
				p, err := reader.readWindow(ctx, v.ReadHistoryRequest_builder{StreamId: id, AfterVersion: uint64(after)}.Build(), limit)
				times = append(times, time.Since(at))
				if err != nil || p.GetThroughVersion() != uint64(updates+1) || len(p.GetRecords()) != min(limit, updates+1-after) {
					t.Fatal(id, after, err)
				}
				for _, rec := range p.GetRecords() {
					idx := i
					if after > 0 {
						idx = fresh + (after-1)*streams + i
					}
					if rec.GetStreamId() != id || rec.GetVersion() != uint64(after+1) || rec.GetPosition() != tokens[idx] || !proto.Equal(rec.GetEvent(), expectedEvent(i, after)) {
						t.Fatal(id, after)
					}
					after++
				}
			}
		}
		printStats(label, streams*(updates+1), time.Since(begin), times)
	}
	verify("rebuild", pageSize)
	if bulk {
		verify("window", widePageSize)
	}
	if g.hybrid {
		reader.replica = replica.read
		verify("merged", pageSize)
		if bulk {
			verify("window-copy", widePageSize)
		}
		fmt.Println("PREFETCH", t.Name(), replica.hits.Load())
	}
	at := time.Now()
	audit := g.auditLog
	if duration := os.Getenv("HYBRID_DURATION"); duration == "steady" || duration == "sustained" || duration == "minute" {
		audit = g.auditTogether
	}
	if err := audit(); err != nil {
		t.Fatal(err)
	}
	fmt.Println("AUDIT", t.Name(), time.Since(at).Microseconds())
	for i := range streams {
		token := tokens[fresh+(updates-1)*streams+i]
		p, err := g.Passed(ctx, v.PassedRequest_builder{Subscriber: replica.name, Token: token}.Build())
		if err != nil || !p.GetPassed() {
			t.Fatal(i, err)
		}
	}
	if os.Getenv("HYBRID_PROFILE_DIR") != "" {
		g.reportCohorts(t, tokens, fresh, streams)
	}
}

func hybridDecision(cart, version int) *v.CommitDecisionRequest {
	id, key := strconv.Itoa(cart), strconv.Itoa(version)
	req := decision(id, key, uint64(version), 1)
	hash := sha256.Sum256([]byte(id + "/" + key))
	req.GetEvents()[0].SetData(hash[:])
	return req
}

func hybridUpdates(duration string, fallback int) int {
	switch duration {
	case "medium":
		return 1024
	case "extended":
		return 2048
	case "steady":
		return 24 * 128
	case "sustained":
		return 5120
	case "minute":
		return 56 * 128
	default:
		return fallback
	}
}

func hybridShape(long bool, duration string, wide bool) (streams, updates, block int) {
	if !long {
		return 512, 128, 65536
	}
	streams = 256
	if wide {
		streams = 4096
	}
	return streams, hybridUpdates(duration, 512) * 256 / streams, 32768
}

func hybridAppend(index, streams int) (int, int) {
	return index % streams, 1 + index/streams
}
