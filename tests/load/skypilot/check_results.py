"""Validate structured generator reports and the captured telemetry."""

import argparse
import csv
import json
import re
import shutil
import subprocess
import sys
from itertools import pairwise
from pathlib import Path

import yaml


def check(results, count):
    ranks = [item["generator"] for item in results]
    if len(results) != count or set(ranks) != set(range(count)):
        raise ValueError("Missing or duplicate generator summary")
    for item in results:
        if item["complete"] is not True:
            raise ValueError("Incomplete generator summary")
        if not re.fullmatch(r"[0-9]+\.[0-9]+", item["start"]):
            raise ValueError("Missing or invalid generator start")
        if item["passed"] < 1 or item["failed"] != 0:
            raise ValueError("Unsuccessful checks")
    return sum(item["passed"] for item in results)


HOST_METRICS = (
    "system.cpu.utilization",
    "system.memory.usage",
    "system.disk.io",
    "system.filesystem.usage",
    "system.network.io",
    "system.cpu.load_average.1m",
)


def verify_hosts(rows, counts, start, end):
    missing = {
        (f"{role}-{rank}", metric)
        for role, count in counts.items()
        for rank in range(count)
        for metric in HOST_METRICS
    }
    for host, metric, first, last, samples in rows:
        if (
            float(first) <= start + 3
            and float(last) >= end - 3
            and int(samples) >= max(1, (end - start) * 0.9)
        ):
            missing.discard((host, metric))
    if missing:
        raise ValueError(f"Missing or incomplete host metrics: {sorted(missing)}")


def stage_duration(load):
    return int(load["DURATION"][:-1]) * (60 if load["DURATION"].endswith("m") else 1)


def check_hosts(db, config, start):
    counts = {role: config[role]["count"] for role in ("app", "db", "otelop", "k6")}
    load = config["workload"]
    duration = stage_duration(load)
    end = start + (duration + 5) * len(load["VUS"].split(",")) - 5
    sql = f"""
        SELECT r.attributes->>'service.instance.id' AS host, s.metric_name,
               min(epoch(p.ts)),max(epoch(p.ts)),count(distinct floor(epoch(p.ts)))
        FROM metric_points p JOIN metric_series s USING(series_key)
        JOIN resources r ON r.resource_hash=s.resource_hash
        WHERE r.service_name='urdr-host' AND epoch(p.ts) BETWEEN {start} AND {end}
        GROUP BY ALL
    """
    rows = subprocess.check_output(
        ["duckdb", "-readonly", "-csv", "-noheader", str(db), "-c", sql], text=True
    )
    verify_hosts(csv.reader(rows.splitlines()), counts, start, end)
    print("Verified host metrics on", sum(counts.values()), "nodes")


def check_generators(db, config, results):
    sql = """
        SELECT DISTINCT s.attributes->>'generator', s.attributes->>'scenario',
                        s.metric_name, epoch(p.ts)
        FROM metric_series s JOIN metric_points p USING(series_key)
        WHERE s.service_name='urdr-k6'
          AND s.metric_name IN ('http_req_duration', 'checks', 'checks.total')
    """
    result = subprocess.check_output(
        ["duckdb", "-readonly", "-csv", "-noheader", str(db), "-c", sql], text=True
    )
    points = {}
    for rank, scenario, name, ts in csv.reader(result.splitlines()):
        points.setdefault((rank, scenario, name.split(".")[0]), set()).add(float(ts))
    load = config["workload"]
    duration = stage_duration(load)
    for item in results:
        rank = str(item["generator"])
        for index, vus in enumerate(load["VUS"].split(",")):
            start = float(item["start"]) + index * (duration + 5)
            end = start + duration
            for metric in ("http_req_duration", "checks"):
                key = (rank, f"vus_{int(vus)}", metric)
                # Allow a late final flush. Ignore later cumulative samples
                # for this scenario while other stages are running.
                times = sorted(min(t, end) for t in points.get(key, ()) if start <= t <= end + 3)
                if not times:
                    raise ValueError(f"Missing k6 metrics: {key}")
                for first, last in pairwise([start, *times, end]):
                    if last - first > 3:
                        raise ValueError(f"Gap in k6 metrics: {key} from {first} to {last}")
    print("Verified k6 metrics on", len(results), "generators")


def check_snapshot(db):
    sql = """
        SELECT
          (SELECT count(*) FROM spans JOIN resources USING (resource_hash)
           WHERE service_name = 'urdr-load'),
          (SELECT count(*) FROM metric_series WHERE service_name = 'urdr-load')
    """
    result = subprocess.check_output(
        ["duckdb", "-readonly", "-csv", "-noheader", str(db), "-c", sql], text=True
    )
    spans, series = map(int, result.strip().split(","))
    if not spans or not series:
        raise ValueError(
            f"Incomplete urdr-load telemetry: {spans} spans, {series} metric series"
        )
    return spans, series


def verify(root, partial):
    config = yaml.safe_load((root / "load.yaml").read_text())
    count = config["k6"]["count"]
    paths = [root / f"k6-{i}" / "summary.json" for i in range(count)]
    try:
        results = [json.loads(path.read_text()) for path in paths]
        passed = check(results, count)
    except (FileNotFoundError, ValueError):
        if partial:
            return
        raise
    print(passed, "checks passed across", count, "generators")
    if config["otelop"]["enabled"]:
        if shutil.which("duckdb"):
            start = max(float(item["start"]) for item in results)
            check_hosts(root / "otelop-0/otelop.duckdb", config, start)
            check_generators(root / "otelop-0/otelop.duckdb", config, results)
            spans, series = check_snapshot(root / "otelop-0/otelop.duckdb")
            print(spans, "urdr-load spans,", series, "metric series")
        else:
            print(
                "DuckDB CLI unavailable. Snapshot contents are unverified.",
                file=sys.stderr,
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--partial", action="store_true")
    args = parser.parse_args()
    verify(args.root, args.partial)
