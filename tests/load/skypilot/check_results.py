"""Reject partial or failed generator reports, including log truncation."""

import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml


def check(text, count):
    results = re.findall(
        r"URDR_RESULT generator=(\d+) checks: (\d+) passed, (\d+) failed", text
    )
    if len(results) != count or {int(i) for i, _, _ in results} != set(range(count)):
        raise ValueError("Missing or duplicate generator summary")
    if any(int(passed) < 1 or int(failed) for _, passed, failed in results):
        raise ValueError("Unsuccessful checks")
    return sum(int(passed) for _, passed, _ in results)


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
    root = Path(sys.argv[1]).parent
    config = yaml.safe_load((root / "load.yaml").read_text())
    if config["otelop"]["enabled"]:
        if shutil.which("duckdb"):
            spans, series = check_snapshot(root / "otelop-0/otelop.duckdb")
            print(spans, "urdr-load spans,", series, "metric series")
        else:
            print(
                "DuckDB CLI unavailable. Snapshot contents are unverified.",
                file=sys.stderr,
            )
    count = config["k6"]["count"]
    print(
        check(Path(sys.argv[1]).read_text(), count),
        "checks passed across",
        count,
        "generators",
    )
