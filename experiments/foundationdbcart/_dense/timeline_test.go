//go:build denseprofile

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

type timeline struct {
	start time.Time
	mu    sync.Mutex
	rows  map[int]map[string][]int64
}

func newTimeline(start time.Time) *timeline {
	return &timeline{start: start, rows: make(map[int]map[string][]int64)}
}

func (v *timeline) record(at time.Time, key string, value int64) {
	if v == nil {
		return
	}
	sec := int(at.Sub(v.start) / time.Second)
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.rows[sec] == nil {
		v.rows[sec] = make(map[string][]int64)
	}
	v.rows[sec][key] = append(v.rows[sec][key], value)
}

type snapshot struct {
	US       int64
	Inflight int
	Files    map[string]string
}

func (v *timeline) monitor(t *testing.T, id string, sem chan struct{}) func() {
	stop := make(chan struct{})
	done := make(chan struct{})
	var samples []snapshot
	sample := func() {
		s := snapshot{time.Since(v.start).Microseconds(), len(sem), map[string]string{}}
		for _, file := range []string{"/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/cpu.max", "/proc/pressure/cpu", "/proc/pressure/io", "/proc/pressure/memory"} {
			b, err := os.ReadFile(file)
			if err != nil {
				t.Error(err)
			}
			s.Files[file] = string(b)
		}
		samples = append(samples, s)
	}
	sample()
	go func() {
		defer close(done)
		for i := 1; ; i++ {
			select {
			case <-stop:
				sample()
				return
			case <-time.After(time.Until(v.start.Add(time.Duration(i) * time.Second))):
				sample()
			}
		}
	}()
	return sync.OnceFunc(func() {
		close(stop)
		<-done
		b, _ := json.Marshal(samples)
		fmt.Println("SAMPLES", id, string(b))
		v.mu.Lock()
		defer v.mu.Unlock()
		for sec, row := range v.rows {
			stats := map[string][3]int64{}
			for k, x := range row {
				p := tails(x)
				stats[k] = [3]int64{int64(len(x)), p[0], p[1]}
			}
			b, _ := json.Marshal(stats)
			fmt.Println("BIN", id, sec, string(b))
		}
	})
}

func TestVariance(t *testing.T) {
	if os.Getenv("PROFILE") != "variance" {
		t.Skip()
	}
	for i, rate := range []int{512, 128, 128, 512, 512, 128, 128, 512} {
		id := fmt.Sprintf("a%03d%02dYF2", rate, i)
		if !t.Run(id, func(t *testing.T) { runArm(t, id, rate, 8, "YF2") }) {
			return
		}
	}
}
