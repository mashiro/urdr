"""Offline accounting for the local App windows, including legacy summaries."""

import json
import math
import re
import sys
from pathlib import Path

import app_budget as b

TIMINGS = ("duration", "blocked", "connecting", "tls_handshaking",
           "sending", "waiting", "receiving")
CPU = ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec")


def instrument(out):
    """Extend the existing protocol overlay without modifying the trial."""
    src = Path("_trial/main.go").read_text()
    for handler in ("handler", "app.Handler(h)"):
        call = f"http.ListenAndServe(addr, {handler})"
        b.require(src.count(call) == 1)
        src = src.replace(call, f"http.ListenAndServe(addr, monitored({handler}))")
    (out / "main.go").write_text(src)
    overlay = out / "overlay.json"
    data = json.loads(overlay.read_text())
    base = "/repo/experiments/foundationdbcart"
    data["Replace"].update({
        f"{base}/_trial/main.go": "/out/main.go",
        f"{base}/_trial/windows_probe.go": f"{base}/_probe/spot.go",
    })
    overlay.write_text(json.dumps(data))


def cpu(text):
    return {key: int(value) for key, value in re.findall(r"(\w+) (\d+)", text)
            if key in CPU}


def throttle(start, end):
    if not all(k in start and k in end for k in CPU):
        return None
    diff = {k: end[k] - start[k] for k in CPU}
    b.require(min(diff.values()) >= 0)
    periods = diff["nr_periods"]
    diff["period_pct"] = 100 * diff["nr_throttled"] / periods if periods else None
    return diff


def parts(p, http, transaction):
    """Partition one VU cycle. Nested timers are diagnostics only."""
    def mean(pair, count):
        n, avg = pair
        b.require(n == count and n > 0 and math.isfinite(avg) and avg >= 0)
        return avg

    iteration = mean(http["iteration"], p.adds)
    duration = blocked = 0
    for op, count in zip(b.APP, p.counts[:4], strict=True):
        values = [mean(http[op][key], count) for key in TIMINGS]
        b.require(math.isclose(values[0], sum(values[4:]), abs_tol=0.001))
        duration += values[0] * count / p.adds
        blocked += values[1] * count / p.adds
    lookup, commit, history, app_other, _ = p.parts
    return {
        "transaction": transaction,
        "commit_other": commit - transaction,
        "lookup": lookup,
        "history": history,
        "app_other": app_other,
        "http_other": duration - sum(p.costs[:4]),
        "blocked": blocked,
        "iteration_other": iteration - duration - blocked,
        "window": p.cycle - iteration,
    }


def line(block, key):
    values = re.findall(rf"^{key} (.+)$", block, re.M)
    b.require(len(values) == 1)
    return values[0]


def detail(block, row):
    before = json.loads(line(block, "before"))
    after = json.loads(line(block, "after"))
    http = json.loads(line(block, "http"))
    p = b.measure(dict(before=before, after=after, version="tuned",
                       adds=row.adds, vus=row.vus, seconds=row.seconds))
    b.require(p.counts[5] == row.counts[0])
    stats = json.loads(line(block, "window"))["commit"]["total"]
    transaction = stats["N"] * stats["Mean"] / 1000 / p.adds
    b.require(abs(transaction - sum(row.costs)) <= 0.0011 * stats["N"] / p.adds)
    split = parts(p, http, transaction)
    b.require(before["cpu"].keys() == after["cpu"].keys())
    usage = {role: throttle(start, after["cpu"][role])
             for role, start in before["cpu"].items()}
    usage["k6"] = throttle(cpu(line(block, "cpu_start")), cpu(line(block, "cpu_end")))
    means = {op: dict(count=n, mean_ms=t)
             for op, n, t in zip(b.OPS, p.counts, p.means, strict=True)}
    totals = {key: sum(http[op][key][0] * http[op][key][1] for op in b.APP) / p.adds
              for key in TIMINGS}
    return dict(handlers=means, http=http, http_ms_per_add=totals, cpu=usage, parts=split)


def parse(text, name="future-history"):
    rows = b.local_rows(name, text)
    blocks = ("\n" + text).split("\nstage ")[1:]
    measured = re.search(r"^(before|after|http|cpu_start|cpu_end) ", text, re.M)
    result = []
    receipts = 0
    for i, (block, row) in enumerate(zip(blocks, rows, strict=True)):
        writes = row.counts[0]
        receipts += writes
        tails = {}
        for op in b.APP:
            rate, _, p95, p99, failed = line(block, rf"{row.vus}\s+{op}").split()
            n = writes - row.adds if op == "CreateCart" else row.adds
            b.require(failed == "0" and abs(float(rate) - n / row.seconds) < 0.051)
            tails[op] = [float(t.removesuffix("ms")) for t in (p95, p99)]
        checks = writes + 2 * row.adds
        phases = json.loads(line(block, "window"))["commit"]
        means = {key: phases[key]["Mean"] / 1000 for key in
                 ("read", "callback", "residual", "total", "stamp")}
        pressure = re.findall(r"^pressure_pct (.+)$", block, re.M)
        item = dict(stage=i, vus=row.vus, adds=row.adds, cycle=row.cycle,
                    checks=checks, receipts=receipts, tails_ms=tails,
                    adds_per_second=row.adds / row.seconds,
                    http_per_second=checks / row.seconds, transaction_ms=means,
                    pressure_pct=json.loads(pressure[0]) if pressure else None)
        if measured:
            item.update(detail(block, row))
        else:
            item["parts"] = dict(zip(("callback", "residual", "other"), row.parts))
        if i:
            result.append(item)
    return result


def report(rows):
    for row in rows:
        print(json.dumps(row, allow_nan=False))
    if len(rows) == 1:
        return
    pairs = {
        2: ((0, 1),),
        5: ((1, 2), (0, 3), (0, 4)),
        8: ((1, 2), (0, 7)),
    }[len(rows)]
    for a, z in pairs:
        x, y = rows[a], rows[z]
        change = y["cycle"] - x["cycle"]
        delta = {key: y["parts"][key] - value for key, value in x["parts"].items()}
        pct = {k: 100 * v / change for k, v in delta.items()} if change else None
        print(json.dumps(dict(stages=[a + 1, z + 1], delta_ms=change, parts_ms=delta,
                              shares_pct=pct), allow_nan=False))


if __name__ == "__main__":
    report(parse(Path(sys.argv[1]).read_text(), *sys.argv[2:]))
