"""Summarize a tune.py log while its traces are still retained by local otelop."""

import collections
import datetime
import json
import re
import statistics
import sys
from pathlib import Path

import run as r

query = """query($from:Time,$to:Time,$after:String) {
  traces(from:$from,to:$to,after:$after,limit:1000,search:"service_name:fdbcart-storage") {
    limit hasNextPage endCursor items { rootSpan { name } durationMs }
  }
}"""


def spans(start, end):
    def utc(value):
        return datetime.datetime.fromtimestamp(value, datetime.UTC).isoformat()

    args = [
        "otelop",
        "query",
        query,
        "-f",
        "from=" + utc(start),
        "-f",
        "to=" + utc(end),
    ]
    cursor = []
    result = collections.defaultdict(list)
    while True:
        page = json.loads(r.cmd(*args, *cursor))["data"]["traces"]
        for item in page["items"]:
            result[item["rootSpan"]["name"].split("/")[-1]].append(item["durationMs"])
        if not page["hasNextPage"]:
            break
        cursor = ["-f", "after=" + page["endCursor"]]
    assert result
    return result


def report(log):
    prev = 0
    for stage in log.split("\nload ")[1:]:
        assert "mismatched SKUs\n" in stage
        vu, seconds, start = stage.splitlines()[0].split()
        end = float(stage.split("\nend ")[1].splitlines()[0])
        rows = stage.split("mismatched SKUs\n")[1].splitlines()[0].split("|")
        adds = int(rows[1])
        delta = adds - prev
        prev = adds
        op = next(line.split() for line in stage.splitlines() if " AddItem " in line)
        assert abs(float(op[2]) - delta / int(seconds)) <= 0.051
        assert re.search(r"^checks: \d+ passed, 0 failed$", stage, re.MULTILINE)
        assert all(
            re.search(r"^" + vu + r" +" + name + r" +.* +0$", stage, re.MULTILINE)
            for name in ("AddItem", "CreateCart", "GetCart", "GetTotals")
        )
        print(vu, seconds, delta, *op[2:], "lag", *rows[3:5])
        groups = collections.defaultdict(list)
        for line in stage.splitlines():
            if line.startswith("sample "):
                for role, cpu, mem in re.findall(
                    r"uf[0-9a-f]{8}([a-z]+)\d*=(\S+)%/(\S+)MiB", line
                ):
                    groups[role].append((float(cpu), float(mem)))
        for role, values in groups.items():
            print(
                role,
                len(values),
                round(statistics.mean(v[0] for v in values), 1),
                max(v[1] for v in values),
            )
        for op, values in sorted(spans(float(start), end).items()):
            if len(values) > 1:
                print(
                    op,
                    len(values),
                    round(
                        statistics.quantiles(values, n=100, method="inclusive")[94], 2
                    ),
                )


if __name__ == "__main__":
    report(Path(sys.argv[1]).read_text())
