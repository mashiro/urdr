package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mashiro/urdr/tools/fleet/internal/spec"
)

// Exercise real scheduling, command polling, export and validation with an
// in-memory SSM service. Only the port-forward byte stream is replaced.
func simulate(t *testing.T, r run, nodes []instance, mode string) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var mu sync.Mutex
	calls := map[string][]string{}
	contents := map[string][]byte{}
	outputs := map[string]string{}
	stop := r.start.Add(r.limit() - 5*time.Minute).Unix()
	log, pre := auditFixture(t, nodes, stop)
	if mode == "ack" {
		log = strings.Replace(log, " 0] <nil>\n--- PASS:", " 1] <nil>\n--- PASS:", 1)
	}
	if mode == "sql" {
		log = strings.Replace(log, "AUDITED receipts", "missing receipts", 1)
	}
	seed := "SEEDED [" + strings.Repeat("1024,", 63) + "1024]"
	r.aws = func(ctx context.Context, region, service, action string, in object, out any) error {
		mu.Lock()
		defer mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if service != "ssm" {
			return errors.New("unexpected service")
		}
		var reply object
		switch action {
		case "describe-instance-information":
			id := in["Filters"].([]object)[0]["Values"].([]string)[0]
			if mode == "online" && id == "i-2" {
				return errors.New("offline")
			}
			reply = object{"InstanceInformationList": []object{{"InstanceId": id, "PingStatus": "Online"}}}
		case "send-command":
			id := in["InstanceIds"].([]string)[0]
			i, _ := strconv.Atoi(strings.TrimPrefix(id, "i-"))
			phase := in["Comment"].(string)
			calls[phase] = append(calls[phase], id)
			if mode == "interrupt" && (phase == "drain" || phase == "diagnose" || phase == "seal" || phase == "export") {
				if deadline, ok := ctx.Deadline(); !ok || deadline.After(r.start.Add(r.limit()-5*time.Minute)) {
					return errors.New("unbounded recovery")
				}
			}
			if mode == "interrupt" && phase == "monitor" {
				cancel()
				return ctx.Err()
			}
			if mode == "driver-lost" && id == "i-5" && (phase == "monitor" || phase == "drain" || phase == "export") {
				return errors.New("driver unreachable")
			}
			if mode == "lost" && id == "i-6" && (phase == "drain" || phase == "seal") {
				script := in["Parameters"].(map[string][]string)["commands"][0]
				if strings.Contains(script, "test ! -f failed") {
					return errors.New("k6 interrupted")
				}
			}
			if id == "i-2" && (phase == mode || mode == "lost" && (phase == "monitor" || phase == "drain" || phase == "export")) {
				return errors.New("unreachable")
			}
			key := phase + id
			text := ""
			switch phase {
			case "monitor":
				text = "running"
				if r.role(i) == "driver" || r.role(i) == "k6" {
					text = "complete"
				}
			case "progress", "export", "seal":
				data := []byte("original")
				if phase != "seal" {
					files := map[string]string{"ready": connection(nodes, stop), "stats": "{}\n"}
					if r.role(i) == "driver" {
						files["driver"], files["pre"], files["seed"] = log, pre, seed
					}
					if r.role(i) == "k6" {
						files["driver"] = fmt.Sprintf("URDR_RESULT generator=%d checks: 5 passed, 0 failed\n", i-r.cart.DB.Count-r.cart.App.Count)
						files["start"] = "1700000000000"
					}
					var buf bytes.Buffer
					z := gzip.NewWriter(&buf)
					_ = json.NewEncoder(z).Encode(files)
					_ = z.Close()
					data = buf.Bytes()
				}
				text = fmt.Sprintf("%d %x", len(data), sha256.Sum256(data))
				if phase == "seal" && mode == "corrupt" {
					data = data[:4]
				}
				contents[key] = data
			}
			outputs[key] = text
			reply = object{"Command": object{"CommandId": key}}
		case "get-command-invocation":
			reply = object{"Status": "Success", "StandardOutputContent": outputs[in["CommandId"].(string)], "ResponseCode": 0}
		default:
			return fmt.Errorf("unexpected %s", action)
		}
		b, _ := json.Marshal(reply)
		return json.Unmarshal(b, out)
	}
	paths := map[string]string{}
	for i := range nodes {
		paths[r.role(i)] = filepath.Join(r.root, "stop")
	}
	tx := func(ctx context.Context, id string, port int, path string, upload bool, size int64, sha string) error {
		if upload {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		data := contents[map[int]string{18988: "progress", 18989: "export", 18990: "seal"}[port]+id]
		if int64(len(data)) != size || fmt.Sprintf("%x", sha256.Sum256(data)) != sha {
			return errors.New("truncated")
		}
		return os.WriteFile(path, data, 0600)
	}
	j := job{run: r, nodes: nodes, paths: paths, tx: tx}
	if (mode == "ok" || mode == "driver-lost") && r.cart == nil {
		progress := "progress-1280"
		if mode == "driver-lost" {
			progress = "progress-768"
			log, _, _ = strings.Cut(log, "STAGE 896 ")
		}
		if err := j.progress(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(filepath.Join(r.root, progress, "results.json")); err != nil {
			t.Fatal(err)
		}
	}
	err := j.execute(ctx)
	if mode == "driver-lost" {
		var result report
		if e := json.Unmarshal([]byte(read(r.root, "results.json")), &result); e != nil || len(result.Stages) != 3 || result.Stages[2].Rate != 768 || !result.Loss || result.Audit != "unconfirmed" || result.Placement != "unconfirmed" {
			t.Fatal("missing partial evidence", e, len(result.Stages), result.Audit, result.Placement)
		}
	}
	if mode == "interrupt" && (!errors.Is(err, context.Canceled) || len(calls["diagnose"]) != 7 || len(calls["drain"]) != 7 || read(r.root, "otelop-0/otelop.duckdb") != "original") {
		t.Fatal("interrupted recovery", calls, err)
	}
	if mode == "lost" && read(r.root, "otelop-0/otelop.duckdb.unconfirmed") != "original" {
		t.Fatal("lost closed original", err)
	}
	if mode == "online" || mode == "install" {
		b, _ := os.ReadFile(filepath.Join(r.root, "errors.log"))
		if len(calls["start"]) != 0 || len(calls["diagnose"]) < 6 || !bytes.Contains(b, []byte("i-2")) {
			t.Fatal(calls, string(b))
		}
	} else {
		if len(calls["export"]) != len(nodes) || len(calls["start"]) != len(nodes) {
			t.Fatal(calls)
		}
		if r.enabled() && len(calls["seal"]) != 1 {
			t.Fatal(calls)
		}
		if mode == "corrupt" || mode == "lost" {
			if _, e := os.Stat(filepath.Join(r.root, "otelop-0", "done")); e == nil {
				t.Fatal("unverified database")
			}
		}
	}
	return err
}

func TestStandard(t *testing.T) {
	for _, telemetry := range []int{0, 1} {
		var c spec.Cart
		if err := json.Unmarshal([]byte(read(".", "cart.json")), &c); err != nil {
			t.Fatal(err)
		}
		c.DB.Count, c.App.Count, c.K6.Count, c.Otelop.Count = 2, 2, 2, telemetry
		c.App.Type = "m7i.xlarge"
		r := run{root: t.TempDir(), start: time.Now(), cart: &c}
		if err := r.save("stop", r.start.Add(r.limit()-5*time.Minute).Unix()); err != nil {
			t.Fatal(err)
		}
		var nodes []instance
		for i, kind := range c.Types() {
			nodes = append(nodes, instance{InstanceId: fmt.Sprintf("i-%d", i), InstanceType: kind, PrivateIpAddress: fmt.Sprintf("10.0.0.%d", i+1)})
		}
		if err := simulate(t, r, nodes, "ok"); err != nil {
			t.Fatal(err)
		}
		if strings.Count(read(r.root, "run.log"), "URDR_RESULT") != 2 {
			t.Fatal("missing summaries")
		}
		path := filepath.Join(r.root, "k6-1", "driver")
		valid := read(r.root, "k6-1/driver")
		for _, bad := range []string{"", valid + valid, strings.Replace(valid, "5 passed", "0 passed", 1), strings.Replace(valid, "0 failed", "1 failed", 1), strings.Replace(valid, "generator=1", "generator=0", 1)} {
			if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
				t.Fatal(err)
			}
			if (job{run: r}).check() == nil {
				t.Fatal("accepted", bad)
			}
		}
	}
}

// TestMixedOrders checks the regional idempotency boundary and role mapping
// when app hosts require a different type from database and k6 hosts.
func TestMixedOrders(t *testing.T) {
	for _, short := range []bool{false, true} {
		var c spec.Cart
		if err := json.Unmarshal([]byte(read(".", "cart.json")), &c); err != nil {
			t.Fatal(err)
		}
		c.App.Type = "m7i.xlarge"
		r := run{root: t.TempDir(), id: "urdr-mixed", cart: &c, start: time.Now(), pool: pool{Types: c.Types(), Subnets: []string{"a", "b"}}}
		var rows []object
		var orders, removed int
		r.aws = func(_ context.Context, region, service, action string, in object, out any) error {
			var result any
			switch action {
			case "create-schedule", "update-schedule":
				result = object{"ScheduleArn": "arn"}
			case "create-fleet":
				overrides := in["LaunchTemplateConfigs"].([]object)[0]["Overrides"].([]object)
				n := in["SpotOptions"].(object)["MinTargetCapacity"].(int)
				if orders == 0 && (n != 3 || len(overrides) != 2 || in["ClientToken"] != r.id) || orders == 1 && (n != 1 || len(overrides) != 1 || overrides[0]["SubnetId"] != "b" || in["ClientToken"] != r.id+"-1") {
					t.Fatal(in)
				}
				if short && orders == 1 {
					n = 0
				}
				var ids []string
				for range n {
					id := fmt.Sprintf("i-%d", len(rows))
					ids = append(ids, id)
					rows = append(rows, object{"InstanceId": id, "State": object{"Name": "running"}, "Placement": object{"AvailabilityZone": "zone-b"}, "InstanceType": overrides[0]["InstanceType"], "InstanceLifecycle": "spot", "SubnetId": "b", "PrivateIpAddress": fmt.Sprintf("10.0.0.%d", len(rows)+1)})
				}
				orders++
				result = object{"FleetId": fmt.Sprint(orders), "Instances": []object{{"InstanceIds": ids}}}
			case "describe-instances":
				result = object{"Reservations": []object{{"Instances": rows}}}
			case "terminate-instances":
				if len(in["InstanceIds"].([]string)) != len(rows) {
					t.Fatal(in)
				}
				for _, row := range rows {
					row["State"] = object{"Name": "terminated"}
				}
			case "delete-fleets":
				removed++
				result = object{"SuccessfulFleetDeletions": []object{{"FleetId": in["FleetIds"].([]string)[0]}}}
			case "describe-fleets":
				return errFleetGone
			case "describe-volumes":
				result = object{"Volumes": []object{}}
			case "get-schedule":
				return noSchedule()
			case "delete-schedule":
				if removed != 2 {
					t.Fatal("incomplete cleanup")
				}
			default:
				t.Fatal(action)
			}
			if out == nil {
				return nil
			}
			b, _ := json.Marshal(result)
			return json.Unmarshal(b, out)
		}
		err := r.execute(t.Context(), func(_ context.Context, nodes []instance) error {
			if short || nodes[1].InstanceId != "i-3" || nodes[2].InstanceId != "i-1" {
				t.Fatal(nodes)
			}
			return nil
		})
		if (err != nil) != short || orders != 2 || removed != 2 || read(r.root, "verified") == "" {
			t.Fatal(err, orders, removed)
		}
	}
}

func TestLaunchTools(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	r := run{cart: &spec.Cart{}}
	if err := r.checkTools(); err == nil {
		t.Fatal("missing session plugin")
	}
	if err := os.WriteFile(filepath.Join(dir, "session-manager-plugin"), nil, 0700); err != nil {
		t.Fatal(err)
	}
	if err := r.checkTools(); err != nil {
		t.Fatal(err)
	}
	r.cart.Otelop.Count = 1
	for _, scenario := range []run{r, {}} {
		if err := scenario.checkTools(); err == nil || !strings.Contains(err.Error(), "duckdb") {
			t.Fatal("missing DuckDB", err)
		}
	}
}
