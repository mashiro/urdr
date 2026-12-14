"""Validate structured generator reports and the captured telemetry."""

import csv
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml


def check(results, count):
    ranks = [item["generator"] for item in results]
    if len(results) != count or set(ranks) != set(range(count)):
        raise ValueError("Missing or duplicate generator summary")
    for item in results:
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


def check_hosts(db, config, start):
    counts = {role: config[role]["count"] for role in ("app", "db", "otelop", "k6")}
    load = config["workload"]
    duration = int(load["DURATION"][:-1]) * (
        60 if load["DURATION"].endswith("m") else 1
    )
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


def check_generators(db, count):
    sql = """
        SELECT DISTINCT s.attributes->>'generator', s.metric_name
        FROM metric_series s JOIN metric_points p USING(series_key)
        WHERE s.service_name='urdr-k6'
    """
    result = subprocess.check_output(
        ["duckdb", "-readonly", "-csv", "-noheader", str(db), "-c", sql], text=True
    )
    missing = {
        (str(i), metric) for i in range(count) for metric in ("http_req_duration", "checks")
    }
    for rank, name in csv.reader(result.splitlines()):
        # k6 exports Rate metrics as multiple counters.
        missing.discard((rank, name.split(".")[0]))
    if missing:
        raise ValueError(f"Missing k6 metrics: {sorted(missing)}")
    print("Verified k6 metrics on", count, "generators")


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


if __name__ == "__main__":
    root = Path(sys.argv[1])
    config = yaml.safe_load((root / "load.yaml").read_text())
    count = config["k6"]["count"]
    results = [
        json.loads((root / f"k6-{i}" / "summary.json").read_text())
        for i in range(count)
    ]
    print(check(results, count), "checks passed across", count, "generators")
    if config["otelop"]["enabled"]:
        if shutil.which("duckdb"):
            start = max(float(item["start"]) for item in results)
            check_hosts(root / "otelop-0/otelop.duckdb", config, start)
            check_generators(root / "otelop-0/otelop.duckdb", config["k6"]["count"])
            spans, series = check_snapshot(root / "otelop-0/otelop.duckdb")
            print(spans, "urdr-load spans,", series, "metric series")
        else:
            print(
                "DuckDB CLI unavailable. Snapshot contents are unverified.",
                file=sys.stderr,
            )
