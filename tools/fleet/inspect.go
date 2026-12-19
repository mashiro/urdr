package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func query(ctx context.Context, db, sql string, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "duckdb", "-readonly", "-no-agent", "-init", "/dev/null", "-json", db)
	cmd.Stdin = strings.NewReader("SET enable_external_access=false;\n" + sql)
	cmd.Stderr = os.Stderr
	b, e := cmd.Output()
	if e != nil {
		return e
	}
	return json.Unmarshal(b, out)
}

// windowSQL counts what a measured window must have left behind: host
// metrics of every rank, spans of the Apps, and the busyness of each
// App's FoundationDB client.
const windowSQL = `WITH m AS (
      SELECT DISTINCT r.service_name AS service, r.attributes->>'service.instance.id' AS instance, s.metric_name
      FROM metric_points p JOIN metric_series s USING(series_key)
      JOIN resources r ON s.resource_hash=r.resource_hash
      WHERE epoch_us(p.ts) >= %[1]d AND epoch_us(p.ts) < %[2]d
    )
    SELECT (SELECT count(*) FROM spans JOIN resources r USING(resource_hash)
            WHERE r.service_name='urdr-fdb-app' AND epoch_us(start_ts) >= %[1]d AND epoch_us(start_ts) < %[2]d) AS spans,
      count(DISTINCT instance) FILTER (WHERE service='urdr-host' AND metric_name='system.cpu.utilization') AS hosts,
      count(DISTINCT instance) FILTER (WHERE service='urdr-fdb-app' AND metric_name='urdr.fdb.client.busyness') AS clients
    FROM m;`

func (r run) inspect(ctx context.Context) error {
	dir := filepath.Join(r.root, "otelop-0")
	db := filepath.Join(dir, "otelop.duckdb")
	if _, err := os.Stat(filepath.Join(dir, "done")); err != nil {
		return err
	}
	if _, err := os.Lstat(db + ".wal"); !os.IsNotExist(err) {
		return fmt.Errorf("unclean DB")
	}
	sha, n, err := digest(db)
	if err != nil || n == 0 || sha != strings.TrimSpace(read(dir, "sha256")) {
		return fmt.Errorf("original digest mismatch")
	}
	if r.cart != nil {
		return r.inspectCart(ctx, db)
	}
	return r.inspectFDB(ctx, db)
}

// inspectFDB checks that each measured window can be explained from the
// receiver's database.
func (r run) inspectFDB(ctx context.Context, db string) error {
	var result report
	if err := json.Unmarshal([]byte(read(r.root, "results.json")), &result); err != nil {
		return err
	}
	if len(result.Stages) == 0 {
		return fmt.Errorf("no measured stage")
	}
	window, _ := time.ParseDuration(r.fdb.Window)
	telemetry := map[string]map[string]float64{}
	for i, s := range result.Stages {
		for _, w := range s.Windows {
			var rows []map[string]float64
			if err := query(ctx, db, fmt.Sprintf(windowSQL, w.Start, w.Start+window.Microseconds()), &rows); err != nil {
				return err
			}
			if len(rows) != 1 {
				return fmt.Errorf("no telemetry")
			}
			row := rows[0]
			if int(row["hosts"]) != len(r.layout.Types()) || int(row["clients"]) != r.fdb.Stages[i].App || row["spans"] < 1 {
				return fmt.Errorf("missing telemetry in stage %s at %d: %v", s.Name, w.Target, row)
			}
			telemetry[fmt.Sprintf("%s-%d", s.Name, w.Target)] = row
		}
	}
	return r.save("telemetry.json", telemetry)
}

var hostMetrics = []string{"system.cpu.utilization", "system.memory.usage", "system.disk.io", "system.filesystem.usage", "system.network.io", "system.cpu.load_average.1m"}

type sample struct {
	Host, Metric             string
	FirstMS, LastMS, Seconds int64
}

func (r run) checkHosts(rows []sample, start, end int64) error {
	present := map[string]bool{}
	for _, row := range rows {
		if row.FirstMS <= start+3000 && row.LastMS >= end-3000 && row.Seconds*10000 >= (end-start)*9 {
			present[row.Host+"/"+row.Metric] = true
		}
	}
	for i := range r.layout.Types() {
		for _, metric := range hostMetrics {
			key := r.name(i) + "/" + metric
			if !present[key] {
				return fmt.Errorf("missing or incomplete %s", key)
			}
		}
	}
	return nil
}
func (r run) inspectCart(ctx context.Context, db string) error {
	var start int64
	for i := range r.cart.K6.Count {
		t, e := strconv.ParseInt(read(r.root, fmt.Sprintf("k6-%d/start", i)), 10, 64)
		if e != nil {
			return e
		}
		start = max(start, t)
	}
	end := start + int64(r.cart.Seconds())*1000
	var counts []struct{ Spans, Series int }
	if e := query(ctx, db, `SELECT (SELECT count(*) FROM spans JOIN resources USING(resource_hash) WHERE service_name='urdr-load') AS spans,(SELECT count(*) FROM metric_series WHERE service_name='urdr-load') AS series;`, &counts); e != nil {
		return e
	}
	if len(counts) != 1 || counts[0].Spans == 0 || counts[0].Series == 0 {
		return fmt.Errorf("missing urdr-load signals")
	}
	var rows []sample
	if e := query(ctx, db, fmt.Sprintf(`SELECT r.attributes->>'service.instance.id' AS host,s.metric_name AS metric,
 min(epoch_ms(p.ts)) AS firstMS,max(epoch_ms(p.ts)) AS lastMS,count(distinct floor(epoch(p.ts))) AS seconds
 FROM metric_points p JOIN metric_series s USING(series_key) JOIN resources r ON r.resource_hash=s.resource_hash
 WHERE r.service_name='urdr-host' AND epoch_ms(p.ts) BETWEEN %d AND %d GROUP BY ALL;`, start, end), &rows); e != nil {
		return e
	}
	if e := r.checkHosts(rows, start, end); e != nil {
		return e
	}
	return r.save("telemetry.json", object{"signals": counts[0], "hosts": rows})
}
