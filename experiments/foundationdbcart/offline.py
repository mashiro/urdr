"""Read local cart measurements only. Print anonymous stage statistics."""
import ast
import csv
import json
import subprocess
import sys
from bisect import bisect_right
from collections import Counter, defaultdict
from itertools import groupby, pairwise
from pathlib import Path
from statistics import correlation, mean


def query(root, sql):
    db = root / "otelop-0/otelop.duckdb"
    out = subprocess.check_output([
        "duckdb", "-init", "/dev/null", "-readonly", str(db), "-csv", "-noheader",
        "-c", "SET threads=1; SET enable_external_access=false; " + sql
    ], text=True)
    return csv.reader(out.splitlines())


def rates(root):
    hosts = defaultdict(list)
    for host, t, *metrics in query(root, """
        WITH points AS (
            SELECT regexp_extract(r.attributes::varchar, 'db-([0-9]+)', 1) h,
                   metric_name, epoch(ts) t, coalesce(value_double, value_int) v,
                   series_key
            FROM metric_points JOIN metric_series m USING(series_key)
            JOIN resources r USING(resource_hash)
            WHERE metric_name IN ('system.disk.operation_time','system.disk.operations',
                                  'system.disk.io_time','system.disk.weighted_io_time')
              AND m.attributes::varchar LIKE '%"nvme0n1"%'
              AND m.attributes::varchar NOT LIKE '%"read"%'
              AND r.attributes::varchar LIKE '%db-%'
        ), deltas AS (
            SELECT h, t, metric_name,
                   (v-lag(v) OVER w)/(t-lag(t) OVER w) AS rate
            FROM points WINDOW w AS (PARTITION BY series_key ORDER BY t)
        )
        SELECT h, round(t),
               max(rate) FILTER (metric_name='system.disk.operations'),
               max(rate) FILTER (metric_name='system.disk.operation_time'),
               max(rate) FILTER (metric_name='system.disk.io_time'),
               max(rate) FILTER (metric_name='system.disk.weighted_io_time')
        FROM deltas GROUP BY ALL ORDER BY 2"""):
        if all(metrics) and "NULL" not in metrics:
            hosts[chr(60 + int(host))].append((float(t), *map(float, metrics)))
    return hosts


def disk(points, start, end):
    left = bisect_right(points, (start, float("inf")))
    right = bisect_right(points, (end, float("inf")))
    _, ops, duration, busy, queue = map(mean, zip(*points[left:right]))
    return ops, 1000 * duration / max(1, ops), busy * 100, queue


def target(rows, skip=0):
    return [x for x in rows if x["stage"] in ("r1-256-2", "r1-256-4")
            and x["interval"] > skip]


def rpc(before, after, name):
    def total(rows, field):
        return sum(row.get(name, {}).get(field, 0) for row in rows)

    def delta(field):
        return total(after, field) - total(before, field)

    return delta("Nanoseconds") / delta("Calls") / 1e6


def placement(cluster):
    roles = defaultdict(list)
    for process in cluster["processes"].values():
        host = chr(60 + int(process["machine_id"], 16))
        for role in process["roles"]:
            roles[role["role"]].append(host)
    return ["".join(sorted(roles[name])) for name in
            ("storage", "log", "commit_proxy", "grv_proxy", "resolver")]


def collect(root, hosts):
    spans = [(float(t), float(ms)) for t, ms in query(root, """
        SELECT epoch(end_ts), (epoch_ns(end_ts)-epoch_ns(start_ts))/1e6
        FROM spans WHERE name LIKE '%/CommitDecision' ORDER BY 1""")]
    stages = list(map(json.loads, (root / "series.jsonl").read_text().splitlines()))
    for i, stage in enumerate(stages):
        vus = stage["vus"]
        if stage["seconds"] != 60 or vus == 32:
            continue
        label = stage["label"]
        key = f"{label}-{vus}-{i % (6 if len(stages) == 24 else 4)}"
        start = stage["before"]["time"]
        add = next(line for line in stage["k6"].splitlines() if "AddItem" in line)
        print(key, "adds/s and p95", add.split()[2], add.split()[4])
        snapshots = [stage["before"], *stage["samples"]]
        for j, (a, b) in enumerate(pairwise(snapshots), 1):
            t, u = a["time"], b["time"]
            if u > start + 60:
                continue
            seq = stage["statuses"][j-1]
            c = json.loads((root / f"{label}-{seq:03}.json").read_text())["cluster"]
            storage, logs, *others = placement(c)
            assert len(storage) == stage["db"]
            io = {h: disk(points, t, u) for h, points in hosts.items()}
            writes = {h: metrics[1] for h, metrics in io.items()}
            sample = [ms for _, ms in spans[bisect_right(spans, (t, float("inf"))):
                                           bisect_right(spans, (u, float("inf")))]]
            commit, ack, lookup, history = [
                rpc(a["rpc"], b["rpc"], op) for op in
                ("CommitDecision", "Ack", "LookupDecision", "ReadHistory")]
            yield dict(stage=key, interval=j, vus=vus, roles=(storage, logs, *others),
                       state=c["data"]["state"]["name"], dt=u-t, offset=c["cluster_controller_timestamp"]-u,
                       commit=commit, ack=ack, lookup=lookup, history=history,
                       probe=c["latency_probe"]["commit_seconds"]*1000,
                       span=mean(sample), count=len(sample), writes=writes,
                       maxima=tuple(map(max, zip(*io.values()))),
                       winner=max(writes, key=writes.get), disk=max(writes.values()),
                       log=max(writes[h] for h in logs),
                       other=max((writes[h] for h in storage if h not in logs), default=0),
                       early=max(disk(hosts[h], t-1, u-1)[1] for h in hosts),
                       late=max(disk(hosts[h], t+1, u+1)[1] for h in hosts))


def corr(rows, field="disk"):
    return round(correlation([x["commit"] for x in rows], [x[field] for x in rows]), 5)


def primary(root, reference=None):
    for label in range(4):
        statuses = [json.loads(p.read_text())["cluster"]
                    for p in root.glob(f"r{label}-???.json")]
        print(label, Counter(tuple(placement(c)) for c in statuses))
        assert all(c["configuration"]["redundancy_mode"] == "double" for c in statuses)
    hosts = rates(root)
    if reference:
        with Path(reference).open() as f:
            ref = {(chr(60 + int(h.split("-")[1])), float(t)): tuple(map(float, values))
                   for t, h, *values in list(csv.reader(f))[1:] if "NULL" not in values}
        actual = {(h, t): tuple(v) for h, points in hosts.items() for t, *v in points}
        assert actual == ref
        print("Matching complete I/O rows", len(actual))
    rows = list(collect(root, hosts))
    with (root / "commit-intervals.csv").open() as f:
        ref = list(csv.DictReader(f))
    for x, y in zip([r for r in rows if r["vus"] == 256], ref, strict=True):
        assert (x["stage"], x["interval"]) == (y["stage"], int(y["interval"]))
        for k in ("commit", "ack", "lookup", "history", "probe"):
            field = "fdb_probe_commit" if k == "probe" else k
            assert abs(x[k] - float(y[field+"_ms"])) < 0.000006
        fields = ("max_host_write_ops_sec", "max_host_write_ms",
                  "max_host_disk_busy_pct", "max_host_avg_queue")
        for value, field in zip(x["maxima"], fields, strict=True):
            assert round(value, 5) == float(y[field])
        x["csv"] = float(y["max_host_write_ms"])
    return rows


def summarize(rows):
    for v in (256, 128):
        data = [x for x in rows if x["vus"] == v]
        groups = [list(g) for _, g in groupby(data, lambda x: x["stage"])]
        print(v, len(data), "spans", sum(x["count"] for x in data))
        for k in ("dt", "offset"):
            print(k, min(x[k] for x in data), max(x[k] for x in data))
        for g in groups:
            print(g[0]["stage"], *g[0]["roles"], "".join(x["winner"] for x in g),
                  corr(g), corr(g, "log"), round(mean(x["commit"] for x in g), 2))
        print("pooled", {k: corr(data, k) for k in
                         ("disk", "log", "early", "late", "ack", "probe", "span",
                          "lookup", "history")})
        four = [x for x in data if x["other"]]
        print("four", corr(four), corr(four, "other"), corr(four, "log"),
              sum(x["winner"] in x["roles"][1] for x in four))
        if len(groups) != 8:
            continue
        for k in ("disk", "log", "csv"):
            if k not in data[0]:
                continue

            def average(group):
                return {f: mean(x[f] for x in group) for f in ("commit", k)}

            by_time = [average(g) for g in zip(*groups, strict=True)]
            centered = [{f: x[f]-average(g)[f] for f in ("commit", k)}
                        for g in groups for x in g]
            drop = [corr([x for x in data if x["stage"] != g[0]["stage"]], k)
                    for g in groups]
            print(k, "raw, ordinal, ordinal 3+, stage, centered, omit stage range",
                  corr(data, k), corr(by_time, k), corr(by_time[2:], k),
                  corr(list(map(average, groups)), k), corr(centered, k),
                  min(drop), max(drop))
            print("adjacent disk earlier/later",
                  *(round(correlation([x["commit"] for g in groups for x in g[i:i+8]],
                                      [x[k] for g in groups for x in g[1-i:9-i]]), 4)
                    for i in (1, 0)))
            for label, subset in [
                ("3+", [x for x in data if x["interval"] > 2]),
                ("trim", sorted(data, key=lambda x: x["commit"])[4:-4]),
                ("healthy", [x for x in data if x["state"] == "healthy"]),
            ]:
                print(label, len(subset), corr(subset, k))
        if "csv" in data[0]:
            errors = [abs(x["disk"]-x["csv"]) for x in data]
            print("CSV absolute error mean/max", mean(errors), max(errors))


def interruptions(root):
    for path in sorted(root.glob("tuned-*/series.jsonl")):
        stages = list(map(json.loads, path.read_text().splitlines()))
        print("saved", len(stages))
        for s in stages:
            n, adds, units, mismatch, received = map(int, s["audit"].split("|"))
            assert n == received == sum(c["events"] for c in s["after"]["counters"])
            assert adds == units and not mismatch
            assert all(c["retries"] == 0 for c in s["after"]["counters"])
        if len(stages) == 8:
            summarize(list(collect(path.parent, rates(path.parent))))
        if len(stages) == 13:
            print("before", stages[-1]["audit"])
            for i in range(129, 135):
                c = json.loads((path.parent / f"r3-{i}.json").read_text())["cluster"]
                print(i, c["generation"], placement(c), c["recovery_state"]["name"],
                      c["fault_tolerance"]["max_zone_failures_without_losing_data"])
            for line in (path.parent / "run.log").read_text().splitlines():
                if line.startswith("ValueError: ([{") and "retries" in line:
                    counters, audit = ast.literal_eval(line.split(": ", 1)[1])
                    n = int(audit.split("|")[0])
                    print("gap", n-sum(c["events"] for c in counters),
                          "retries", sum(c["retries"] for c in counters))


if __name__ == "__main__":
    root = Path(sys.argv[1])
    rows = primary(root, *sys.argv[2:])
    for skip in (0, 1, 2):
        group = target(rows, skip)
        print("r1", len(group), {k: corr(group, k) for k in
              ("disk", "csv", "log", "other", "early", "late", "ack", "span", "probe")})
        for stage, visit in groupby(group, lambda x: x["stage"]):
            visit = list(visit)
            print(stage, len(visit), corr(visit), corr(visit, "log"))
    summarize(rows)
    interruptions(root.parent)
