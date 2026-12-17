//go:build denseprofile

package main

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func census(t *testing.T, id, stage string) {
	t.Helper()
	ctx := t.Context()
	c, err := pgx.Connect(ctx, "host=/var/run/postgresql user=postgres dbname=postgres")
	if err != nil {
		t.Fatal(err)
	}
	var sql string
	var active, clients int
	err = c.QueryRow(ctx, `SELECT split_part(split_part(pg_read_file('/sys/fs/cgroup/cpu.stat',0,4096),E'\n',1),' ',2),
 count(*) filter(where state='active'),count(*) FROM pg_stat_activity WHERE backend_type='client backend' AND pid<>pg_backend_pid()`).Scan(&sql, &active, &clients)
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("EVENT_TRACE") != "" && (stage == "idle" || stage == "ready") {
		idleStats(t, c, stage)
	}
	if err = c.Close(ctx); err != nil {
		t.Fatal(err)
	}
	read := func(path string) string {
		b, e := os.ReadFile(path)
		if e != nil {
			t.Fatal(e)
		}
		return strings.TrimSpace(string(b))
	}
	fd, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	sockets := 0
	for _, f := range fd {
		link, _ := os.Readlink("/proc/self/fd/" + f.Name())
		if strings.HasPrefix(link, "socket:") {
			sockets++
		}
	}
	pid := read("/tmp/server.pid")
	fmt.Println("STATE", id, stage, time.Now().UnixMicro(), ticks(read("/proc/self/stat")), ticks(read("/proc/"+pid+"/stat")), sql, runtime.NumGoroutine(), len(fd), sockets, active, clients)
}

func TestHistory(t *testing.T) {
	if os.Getenv("PROFILE") != "history" {
		t.Skip()
	}
	arm := func(id string, rate, seconds int, label string) {
		if !t.Run(id, func(t *testing.T) { runArm(t, id, rate, seconds, label) }) {
			t.FailNow()
		}
		census(t, id, "closed")
	}
	census(t, "process", "new")
	if os.Getenv("CASE") == "seed" {
		for i := 0; i < 4; i++ {
			arm(fmt.Sprintf("a400%02dUF2", i), 400, 25, "UF2")
		}
		return
	}
	warmAt := os.Getenv("DD_WARM_AT")
	if warmAt != "" {
		target, err := time.ParseDuration(warmAt)
		if err != nil {
			t.Fatal(err)
		}
		for i, offset := range []time.Duration{8 * time.Second, 3 * time.Second} {
			time.Sleep(target - offset - serverAge(t))
			statusProbe(t, fmt.Sprintf("pre%d", i))
		}
		time.Sleep(target - serverAge(t))
	}
	arm("a12800YF2", 128, 2, "YF2")
	idle := time.Now().Add(2 * time.Second)
	if warmAt != "" {
		statusProbe(t, "afterWarm")
	}
	time.Sleep(time.Until(idle))
	census(t, "process", "idle")
	time.Sleep(5 * time.Second)
	census(t, "process", "ready")
	arm("a12801YF2", 128, 8, "YF2")
	time.Sleep(time.Second)
	census(t, "process", "done")
	if warmAt != "" {
		statusProbe(t, "afterScore")
	}
}
