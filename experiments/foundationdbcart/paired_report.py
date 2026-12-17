"""Read a completed run in LOAD_RESULTS and print the measurement tables."""

import csv
import json
import os
import re
import statistics
import subprocess
from pathlib import Path

from spot import schedule, verify_calls


def diff(row, layer, op, key="Calls"):
    return [
        a.get(op, {}).get(key, 0) - b.get(op, {}).get(key, 0)
        for a, b in zip(row["after"][layer], row["before"][layer])
    ]


def table(header, rows):
    print("\n|" + header + "|")
    print("|" + "---|" * (header.count("|") + 1))
    for values in rows:
        print("|" + "|".join(map(str, values)) + "|")


def report(root):
    rows = [
        json.loads(line) for line in (root / "series.jsonl").read_text().splitlines()
    ]
    expected = [
        (f"r{i}", v, n, g, vu, d)
        for i, (v, n, g, levels) in enumerate(schedule())
        for vu, d in [(128, 40)] + [(l, 60) for l in levels]
    ]
    assert [
        (r["label"], r["version"], r["db"], r["gateways"], r["vus"], r["seconds"])
        for r in rows
    ] == expected
    windows, performance, operations, placement = [], [], [], []
    for r in rows:
        adds = r["adds"]
        verify_calls(r["version"], r["calls"], adds)
        _, _, rate, _, p95, p99, fail = next(
            l.split() for l in r["k6"].splitlines() if " AddItem " in l
        )
        assert abs(float(rate) - adds / r["seconds"]) < 0.051 and int(fail) == 0
        checks = int(re.search(r"checks: (\d+) passed, 0 failed", r["k6"])[1])
        assert checks == 2 * adds + r["calls"]["CommitDecision"]
        if r["seconds"] != 60:
            continue
        i = r["label"] + "-" + str(r["vus"]) + "-" + str(len(windows) % 5 + 1)
        t = float(r["k6"].splitlines()[0])
        windows.append({"i": i, "t": t, "e": t + 60})
        backlog = max(
            sum(g["events"] for g in s["counters"]) - s["progress"]
            for s in r["samples"]
        )
        lag = "/".join(f"{float(x):.1f}" for x in r["lag"][1:-1].split(","))
        retries = [
            sum(g[k] for g in r["after"]["counters"])
            - sum(g[k] for g in r["before"]["counters"])
            for k in ("retries", "conflicts")
        ]
        performance.append(
            [
                i,
                rate,
                p95[:-2],
                p99[:-2],
                checks,
                *retries,
                lag,
                backlog,
                r["after"]["progress"],
            ]
        )
        cells = []
        for op in ("LookupDecision", "ReadHistory", "CommitDecision", "Pull", "Ack"):
            count = sum(diff(r, "rpc", op))
            cells.append(
                f"{count}/{sum(diff(r, 'rpc', op, 'Nanoseconds')) / count / 1e6:.2f}"
            )
        operations.append(
            [
                i,
                "/".join(map(str, diff(r, "apps", "AddItem"))),
                "/".join(map(str, diff(r, "rpc", "CommitDecision"))),
                *cells,
            ]
        )
        samples = []
        for seq in r["statuses"]:
            c = json.loads((root / f"{r['label']}-{seq:03}.json").read_text())[
                "cluster"
            ]
            if t <= c["cluster_controller_timestamp"] < t + 60:
                samples.append(c)

        def roles(c, role):
            return sorted(
                (int(p["locality"]["machineid"], 16), a)
                for p in c["processes"].values()
                for a in p["roles"]
                if a["role"] == role
            )

        assert all(
            len(roles(c, "coordinator")) == 3 and len(roles(c, "storage")) == r["db"]
            for c in samples
        )

        def hosts(role, samples=samples):
            return ",".join(
                map(str, sorted({h for c in samples for h, _ in roles(c, role)}))
            )

        queries = [
            round(
                statistics.mean(
                    a["total_queries"]["hz"]
                    for c in samples
                    for h, a in roles(c, "storage")
                    if h == rank
                )
            )
            for rank in range(5, 5 + r["db"])
        ]
        moving = sum(
            any(
                c["data"]["moving_data"][k]
                for k in ("in_queue_bytes", "in_flight_bytes")
            )
            for c in samples
        )
        limited = sum(
            c["qos"]["performance_limited_by"]["name"] != "workload" for c in samples
        )
        placement.append(
            [
                i,
                len(samples),
                moving,
                limited,
                hosts("commit_proxy"),
                hosts("log"),
                "/".join(map(str, queries)),
            ]
        )
    table(
        "Run-VUs|Add/s|p95|p99|Checks|Retries|Conflicts|Lag p95/p99|Peak sampled|Receipts",
        performance,
    )
    table("Run-VUs|App adds|Gateway commits|Lookup|History|Commit|Pull|Ack", operations)
    table(
        "Run-VUs|Samples|Moving|Limited|Commit proxy|Log|Storage queries/s", placement
    )
    (root / "windows.json").write_text(json.dumps(windows))
    subprocess.run(
        ["duckdb", "-readonly", "otelop-0/otelop.duckdb"],
        input=Path(__file__).with_name("paired.sql").read_text(),
        text=True,
        cwd=root,
        check=True,
    )
    spans = list(csv.DictReader((root / "spans.csv").open()))
    hosts = list(csv.DictReader((root / "metrics.csv").open()))
    assert (
        len(hosts) == 11 * len(windows) and min(int(h["samples"]) for h in hosts) >= 54
    )
    active = {r["label"]: {"gateway": r["gateways"], "db": r["db"]} for r in rows}

    def summary(i, role):
        group = [h for h in hosts if h["i"] == i and h["host"].startswith(role + "-")]
        group = sorted(group, key=lambda h: int(h["host"].split("-")[1]))[
            : active[i.split("-")[0]].get(role)
        ]
        return "/".join(
            f"{statistics.mean(float(h[k]) for h in group):.1f}"
            for k in ("busy", "disk", "net")
        )

    def span(i, op):
        s = next(s for s in spans if s["i"] == i and s["op"] == op)
        return s["spans"] + "/" + s["p95"]

    ops = ["LookupDecision", "ReadHistory", "CommitDecision", "Pull", "Ack"]
    table(
        "Run-VUs|" + "|".join(ops),
        [[w["i"], *[span(w["i"], op) for op in ops]] for w in windows],
    )
    layers = ["app", "gateway", "db", "sql", "k6", "otelop"]
    table(
        "Run-VUs|" + "|".join(layers),
        [[w["i"], *[summary(w["i"], role) for role in layers]] for w in windows],
    )


if __name__ == "__main__":
    report(Path(os.environ["LOAD_RESULTS"]))
