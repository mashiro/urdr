package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// auditFixture builds a three-host run with two replicas per key family.
// Each status includes traffic on all three storage processes.
func auditFixture(t *testing.T, nodes []instance, stop int64) (string, string) {
	t.Helper()
	encode := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	owners := object{}
	for i, key := range []string{"head", "history", "outcome"} {
		pair := fmt.Sprintf("%s:4501,%s:4501", nodes[i].PrivateIpAddress, nodes[(i+1)%3].PrivateIpAddress)
		owners[key] = object{pair: 1}
	}
	status := func(ts int64) string {
		processes := object{}
		for i, node := range nodes[:3] {
			rank := fmt.Sprint(i + 1)
			for port, class := range []string{"transaction", "storage"} {
				id := class + rank
				roles := []object{{"role": "log"}, {"role": "coordinator"}}
				if class == "storage" {
					r := object{"role": "storage", "id": id, "stored_bytes": 4000000}
					for _, name := range []string{"bytes_queried", "mutations", "mutation_bytes", "total_queries"} {
						r[name] = object{"counter": ts - (stop - 600)}
					}
					roles = []object{r}
				}
				processes[id] = object{"address": fmt.Sprintf("%s:%d", node.PrivateIpAddress, 4500+port), "class_type": class,
					"locality": object{"processid": id, "machineid": rank, "zoneid": rank}, "roles": roles}
			}
		}
		return encode(object{"cluster": object{
			"connection_string": connection(nodes, stop), "cluster_controller_timestamp": ts,
			"generation": 2, "database_available": true, "full_replication": true,
			"configuration": object{"storage_engine": "ssd-2", "redundancy_mode": "double", "coordinators_count": 3},
			"data":          object{"state": object{"healthy": true, "min_replicas_remaining": 2}, "partitions_count": 4, "moving_data": object{"in_flight_bytes": 0}},
			"processes":     processes,
		}})
	}
	var b strings.Builder
	placement := "BOUNDARIES 4\nPLACEMENT " + encode(owners) + "\n"
	b.WriteString(placement)
	n := 65536
	for i, rate := range []int{512, 640, 768, 896, 1024, 1280} {
		start := stop - 500 + int64(i)*60
		fmt.Fprintf(&b, "STAGE %d %d\n", rate, start*1000)
		for _, offset := range []int64{10, 30, 49} {
			fmt.Fprintln(&b, "STATUS", status(start+offset))
		}
		window := func(label string, sec int) {
			fmt.Fprintln(&b, label, encode(object{"Offered": rate * sec, "OK": rate * sec, "Rate": rate, "P99US": 100}))
		}
		window("WARM", 10)
		window("MEASURE", 40)
		for range 4 {
			window("TEN", 10)
		}
		b.WriteString("BACKLOG {\"Complete\":true}\nDRAIN 1\n")
		n += 50 * rate
	}
	b.WriteString(placement)
	ack := fmt.Sprintf("PROGRESS ms committed/acked/backlog %d [%d %d 0] <nil>\n", (stop-10)*1000, n, n)
	b.WriteString(ack)
	fmt.Fprintf(&b, "AUDITED receipts %d units %d\n", n, 2*n)
	fmt.Fprintf(&b, "DURABLE {\"Confirmed\":%d,\"Lost\":0,\"Invalid\":0,\"MissingAfterError\":0,\"Unconfirmed\":0}\n", n)
	b.WriteString(ack + "--- PASS: TestCapacityRun\n")
	return b.String(), status(stop - 550)
}

func TestFinalAudit(t *testing.T) {
	const stop = 1800000000
	nodes := []instance{{PrivateIpAddress: "192.0.2.1"}, {PrivateIpAddress: "192.0.2.2"}, {PrivateIpAddress: "192.0.2.3"}}
	cluster := connection(nodes, stop)
	log, pre := auditFixture(t, nodes, stop)
	moving := strings.Replace(log, `"in_flight_bytes":0`, `"in_flight_bytes":1`, 1)
	original, err := verify(moving, pre, cluster, stop)
	if err == nil || original.Audit != "verified" || original.Placement == "verified" {
		t.Fatal("expected verified audit and rejected placement")
	}
	result, err := verify(log, pre, cluster, stop)
	if err != nil || len(result.Stages) != 6 || result.Audit != "verified" || result.Placement != "verified" {
		t.Fatal(err, result.Audit, result.Placement)
	}
	for _, fault := range []string{"before", "after", "backlog", "sql", "units", "durable", "lost", "pass", "placement", "missing status", "generation", "wrong rate"} {
		t.Run(fault, func(t *testing.T) {
			lines := strings.Split(log, "\n")
			sql := slices.IndexFunc(lines, func(s string) bool { return strings.HasPrefix(s, "AUDITED ") })
			switch fault {
			case "before":
				lines[sql-1] = ""
			case "after":
				lines[sql+2] = ""
			case "backlog":
				lines[sql+2] = strings.Replace(lines[sql+2], " 0]", " 1]", 1)
			case "sql":
				lines[sql] = ""
			case "units":
				lines[sql] += "0"
			case "durable":
				lines[sql+1] = ""
			case "lost":
				lines[sql+1] = strings.Replace(lines[sql+1], "\"Lost\":0", "\"Lost\":1", 1)
			case "pass":
				lines[sql+3] = ""
			case "placement":
				lines[sql-2] = ""
			case "missing status":
				lines[slices.IndexFunc(lines, func(s string) bool { return strings.HasPrefix(s, "STATUS ") })] = ""
			case "generation":
				lines = []string{strings.Replace(log, "\"generation\":2", "\"generation\":3", 1)}
			case "wrong rate":
				lines = []string{strings.Replace(log, "STAGE 512 ", "STAGE 513 ", 1)}
			}
			if _, err := verify(strings.Join(lines, "\n"), pre, cluster, stop); err == nil {
				t.Fatal("credited incomplete run")
			}
		})
	}
}
