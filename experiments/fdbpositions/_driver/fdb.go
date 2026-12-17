package main

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
)

var owned = flag.Bool("owned", false, "serialize dense writes by shard and count sparse events atomically")

type sample struct {
	result
	duration                    time.Duration
	conflicts, unknown, retries int
	replay                      bool
	err                         error
}

func attempt(tx fdb.Transaction, s space, c command) ([]record, bool, error) {
	// Pipeline the counter read too so A pays no artificial extra round trip.
	futures := map[string]fdb.FutureByteSlice{}
	for _, k := range []string{s.source + "h" + number(uint64(c.streams[0])), s.source + "o" + number(uint64(c.streams[0])) + number(c.id)} {
		futures[k] = tx.Get(fdb.Key(k))
	}
	if !s.sparse {
		key := lane{s.source, route(c.streams[0])}.counter()
		futures[key] = tx.Get(fdb.Key(key))
	}
	b, e := s.plan(c, func(k string) (string, error) {
		f := futures[k]
		if f == nil {
			f = tx.Get(fdb.Key(k))
		}
		v, e := f.Get()
		return string(v), e
	}, nil)
	if e != nil || b.replay {
		return b.rows, b.replay, e
	}
	for _, m := range b.writes {
		switch {
		case m.offset > 0:
			tx.SetVersionstampedKey(fdb.Key(binary.LittleEndian.AppendUint32([]byte(m.key), uint32(m.offset))), []byte(m.value))
		case m.offset < 0:
			tx.SetVersionstampedValue(fdb.Key(m.key), binary.LittleEndian.AppendUint32([]byte(m.value), uint32(-m.offset)))
		default:
			tx.Set(fdb.Key(m.key), []byte(m.value))
		}
	}
	var stamp fdb.FutureKey
	if s.sparse {
		if *owned {
			// The four workloads submit one stream per command, including siblings.
			l := lane{s.source, route(c.streams[0])}
			tx.Add(fdb.Key(l.counter()), binary.LittleEndian.AppendUint64(nil, uint64(len(b.rows))))
		}
		stamp = tx.GetVersionstamp()
	}
	if e = tx.Commit().Get(); e != nil {
		return nil, false, e
	}
	if stamp == nil {
		return b.rows, false, nil
	}
	v, e := stamp.Get()
	if e != nil {
		return nil, false, e
	}
	if len(v) != 10 {
		return nil, false, errors.New("bad commit stamp")
	}
	return b.resolved(string(v)), false, nil
}

func submit(o *ownership, db fdb.Database, s space, c command) (x sample) {
	start := time.Now()
	defer func() { x.duration = time.Since(start) }()
	x.c = c
	if *owned && !s.sparse {
		gate := o.gate(c)
		gate.Lock()
		defer gate.Unlock()
	}
	tx, e := db.CreateTransaction()
	if e != nil {
		x.err = e
		return
	}
	for {
		x.rows, x.replay, x.err = attempt(tx, s, c)
		var f fdb.Error
		if !errors.As(x.err, &f) {
			return
		}
		switch f.Code {
		case 1020:
			x.conflicts++
		case 1021:
			x.unknown++
		}
		if e = tx.OnError(f).Get(); e != nil {
			x.err = e
			return
		}
		x.retries++
	}
}

func scan(db fdb.Database, s space) (map[string]string, error) {
	data := map[string]string{}
	r, e := fdb.PrefixRange([]byte(s.source))
	if e != nil {
		return nil, e
	}
	for {
		page, e := db.ReadTransact(func(tx fdb.ReadTransaction) (any, error) {
			return tx.GetRange(r, fdb.RangeOptions{Limit: 256}).GetSliceWithError()
		})
		if e != nil {
			return nil, e
		}
		rows := page.([]fdb.KeyValue)
		if len(rows) == 0 {
			return data, nil
		}
		for _, kv := range rows {
			data[string(kv.Key)] = string(kv.Value)
		}
		r.Begin = fdb.Key(string(rows[len(rows)-1].Key) + "\x00")
	}
}

type report struct {
	Owned                                                                          bool `json:",omitempty"`
	Source, Layout, Workload                                                       string
	Pair, Workers, Commands, Success, Errors, Conflicts, Unknown, Retries, Replays int
	Seconds, CommandsPerSecond, P95ms, P99ms                                       float64
	FirstError, Audit                                                              string
}

func run(db fdb.Database, layout, name string, pair, workers int, cs []command) bool {
	s := space{fmt.Sprintf("positions/%x/", randBytes()), layout == "B"}
	r := report{Owned: *owned, Source: s.source, Layout: layout, Workload: name, Pair: pair, Workers: workers, Commands: len(cs)}
	xs := make([]sample, len(cs))
	var wg sync.WaitGroup
	var next atomic.Int64
	var gates ownership
	start := time.Now()
	for range workers {
		wg.Go(func() {
			for {
				i := int(next.Add(1)) - 1
				if i >= len(cs) {
					return
				}
				xs[i] = submit(&gates, db, s, cs[i])
			}
		})
	}
	wg.Wait()
	r.Seconds = time.Since(start).Seconds()
	var durations []time.Duration
	var results []result
	for _, x := range xs {
		r.Conflicts += x.conflicts
		r.Unknown += x.unknown
		r.Retries += x.retries
		if x.err != nil {
			r.Errors++
			if r.FirstError == "" {
				r.FirstError = x.err.Error()
			}
			continue
		}
		if x.replay {
			r.Replays++
		}
		results = append(results, x.result)
		durations = append(durations, x.duration)
	}
	r.Success = len(results)
	r.CommandsPerSecond = float64(r.Success) / r.Seconds
	slices.Sort(durations)
	if r.Success > 0 {
		r.P95ms = float64(durations[(95*r.Success-1)/100]) / 1e6
		r.P99ms = float64(durations[(99*r.Success-1)/100]) / 1e6
	}
	// Simulate a lost reply outside the timed interval.
	replay := submit(&gates, db, s, cs[0])
	data, e := scan(db, s)
	if e == nil && *owned {
		e = s.auditOwned(results, data)
	} else if e == nil {
		e = s.audit(results, data)
	}
	if e == nil && (replay.err != nil || !replay.replay || !slices.Equal(replay.rows, xs[0].rows)) {
		e = fmt.Errorf("retry failed to recover original positions: %v", replay.err)
	}
	r.Audit = "pass"
	if e != nil {
		r.Audit = e.Error()
	}
	if err := json.NewEncoder(os.Stdout).Encode(r); err != nil {
		log.Fatal(err)
	}
	return e == nil && r.Errors == 0
}

func randBytes() []byte {
	b := make([]byte, 16)
	rand.Read(b)
	return b
}

func main() {
	file := flag.String("cluster", "", "disposable local cluster file")
	n := flag.Int("commands", 2048, "commands per arm")
	workers := flag.Int("workers", 16, "closed-loop clients")
	pairs := flag.Int("pairs", 4, "paired repetitions")
	flag.Parse()
	if (*owned && *workers != 2) || *file == "" || !validCommands(*n) || *workers < 1 || *workers > 64 || *pairs < 1 || *pairs > 8 {
		log.Fatal("invalid trial bounds")
	}
	fdb.MustAPIVersion(740)
	db := fdb.MustOpenDatabase(*file)
	if e := db.Options().SetTransactionTimeout(15000); e != nil {
		log.Fatal(e)
	}
	if e := db.Options().SetTransactionRetryLimit(100); e != nil {
		log.Fatal(e)
	}
	for _, name := range []string{"uniform", "shard", "hot", "batch"} {
		cs := schedule(name, *n)
		for i := range *pairs {
			for _, layout := range []string{"AB", "BA"}[i%2] {
				if !run(db, string(layout), name, i+1, *workers, cs) {
					os.Exit(1)
				}
			}
		}
	}
}
