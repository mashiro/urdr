package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

func attrs(values map[string]string) []object {
	var a []object
	for k, v := range values {
		a = append(a, object{"key": k, "value": object{"stringValue": v}})
	}
	return a
}
func send(t *testing.T, url string, data object) {
	t.Helper()
	b, _ := json.Marshal(data)
	resp, err := http.Post(url, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != 200 {
		t.Fatal(resp.Status)
	}
}

// TestOriginal runs a private receiver, then exercises the actual byte
// transfer and read-only queries. No cloud tools or accounts are involved.
func TestOriginal(t *testing.T) {
	if os.Getenv("FLEET_SMOKE") != "1" {
		t.Skip("set FLEET_SMOKE=1 with otelop and duckdb installed")
	}
	root := t.TempDir()
	db := filepath.Join(root, "original.duckdb")
	var listeners []net.Listener
	cmd := exec.Command("otelop", "start", "--foreground", "--storage-path", db)
	for _, name := range []string{"--http", "--otlp-grpc", "--otlp-http"} {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, ln)
		cmd.Args = append(cmd.Args, name, ln.Addr().String())
	}
	for _, l := range listeners {
		_ = l.Close()
	}
	cmd.Env = []string{"HOME=" + root, "PATH=" + os.Getenv("PATH")}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()
	addr := listeners[2].Addr().String()
	for i := range 100 {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = conn.Close()
			break
		}
		if i == 99 {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	base := "http://" + addr + "/v1/"
	start := time.Now().Add(-420 * time.Second).UnixMilli()
	var rows []stage
	cart := spec.Cart{DB: spec.Role{Count: 1}, App: spec.Role{Count: 1}, K6: spec.Role{Count: 1}, Otelop: spec.Role{Count: 1}, VUs: "1", Duration: "5s"}
	for i, rate := range rates {
		ms := start + int64(i*60000)
		rows = append(rows, stage{Rate: rate, Start: ms})
		ts := (ms + 20000) * 1000000
		var metrics []object
		point := func(service, host, name string, labels map[string]string, nanos int64) {
			resource := object{"attributes": attrs(map[string]string{"service.name": service, "service.instance.id": host})}
			data := object{"attributes": attrs(labels), "timeUnixNano": fmt.Sprint(nanos), "asDouble": 1}
			metric := object{"name": name, "gauge": object{"dataPoints": []object{data}}}
			metrics = append(metrics, object{"resource": resource, "scopeMetrics": []object{{"metrics": []object{metric}}}})
		}
		for rank := range 7 {
			point("urdr-host", fmt.Sprintf("fdb-%d", rank), "system.cpu.time", nil, ts)
		}
		for _, host := range []string{"gateway-3", "gateway-4"} {
			point("urdr-fdb-gateway", host, "urdr.commands", nil, ts)
		}
		point("urdr-k6", "generator", "http_reqs", map[string]string{"rate": fmt.Sprint(rate), "phase": "earlythree"}, ts)
		if i == 0 {
			point("urdr-load", "app-0", "urdr.commands", nil, ts)
			for rank := range 4 {
				for _, metric := range hostMetrics {
					for j := range 6 {
						point("urdr-host", cart.Name(rank), metric, nil, (start+int64(j*1000))*1000000)
					}
				}
			}
		}
		send(t, base+"metrics", object{"resourceMetrics": metrics})
		for k, name := range []string{"urdr-fdb-writer", "urdr-load"} {
			resource := object{"attributes": attrs(map[string]string{"service.name": name, "urdr.fdb.phase": "earlythree"})}
			span := object{"name": "write", "traceId": fmt.Sprintf("%032x", 2*i+k+1), "spanId": fmt.Sprintf("%016x", 2*i+k+1), "kind": 1, "startTimeUnixNano": fmt.Sprint(ts), "endTimeUnixNano": fmt.Sprint(ts + 100000)}
			send(t, base+"traces", object{"resourceSpans": []object{{"resource": resource, "scopeSpans": []object{{"spans": []object{span}}}}}})
		}
	}
	time.Sleep(2 * time.Second)
	if err := cmd.Process.Signal(os.Interrupt); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if _, e := os.Stat(db + ".wal"); !os.IsNotExist(e) {
		t.Fatal("receiver WAL")
	}
	hash, size, err := digest(db)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(root, "otelop-0")
	if err = os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	go func() {
		defer func() { _ = b.Close() }()
		f, e := os.Open(db)
		if e == nil {
			defer func() { _ = f.Close() }()
			_, _ = f.WriteTo(b)
		}
	}()
	if err = stream(a, filepath.Join(dir, "otelop.duckdb"), false, size, hash); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"done": "", "sha256": hash} {
		if err = os.WriteFile(filepath.Join(dir, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	r := run{root: root}
	if err = r.save("results.json", report{Stages: rows}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = r.inspect(ctx); err != nil {
		t.Fatal(err)
	}
	if err = os.Mkdir(filepath.Join(root, "k6-0"), 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "k6-0/start"), []byte(fmt.Sprint(start)), 0600); err != nil {
		t.Fatal(err)
	}
	r.cart = &cart
	if err = r.inspect(ctx); err != nil {
		t.Fatal(err)
	}
	t.Log("verified", size, hash)
	if err = os.WriteFile(filepath.Join(dir, "otelop.duckdb.wal"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if r.inspect(ctx) == nil {
		t.Fatal("accepted WAL")
	}
}
