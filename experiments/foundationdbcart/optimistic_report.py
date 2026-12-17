"""Validate and print the local ABBA series without Docker."""

import json
import re
import sys
from pathlib import Path

from app_budget import APP, check, require
from app_windows import cpu, line, throttle
from optimistic import measurements


def pair(a, b):
    gain = (b[0] / a[0] - 1) * 100
    return gain, b[0] * 100 >= a[0] * (97 if a[1] == 32 else 103) and all(
        y <= x for x, y in zip(a[2], b[2], strict=True))


def report(text):
    require(__debug__ and "fsync on, synchronous_commit on" in text)
    blocks = text.split("\narm ")[1:]
    total = events = 0
    stages = []
    for i, (arm, block) in enumerate(zip("AB" + "ABBA" * 3, blocks, strict=True)):
        vus, seconds = (128, 10) if i < 2 else ((32, 128, 256)[(i - 2) // 4], 20)
        require(block.startswith(arm + "\n") and line(block, "stage") == f"{i} 160 {vus} {seconds}")
        n, k, lookup, commits, history, wait = measurements(block)
        require(lookup == (n + k if arm == "A" else 2 * k))
        pages = json.loads(line(block, "window"))
        require(pages["AddItem"]["equal"]["N"] == lookup - 2 * k)
        require(pages["AddItem"]["fetch"]["N"] == k)
        require(pages["GetCart"]["fetch"]["N"] == pages["GetTotals"]["equal"]["N"] == n)
        check(block, 3 * n + k)
        total += n
        events += commits
        require(f"'events': {events}," in line(block, "audit"))
        require(f"progress {events} " in line(block, "audit"))
        require(re.search(rf"^{events}\|{total}\|{total}\|[\d.]+\|[\d.]+\|0$", block, re.M))
        tails = []
        for op in APP[1:]:
            rate, _, p95, p99, fails = line(block, rf"{vus}\s+{op}").split()
            require(fails == "0" and abs(float(rate) - n / seconds) < .051)
            tails.extend(float(v.removesuffix("ms")) for v in (p95, p99))
        stages.append((n / seconds, vus, tails))
        pressure = json.loads(line(block, "pressure_pct"))
        start, end = [json.loads(line(block, t))["cpu"] for t in ("before", "after")]
        start["k6"], end["k6"] = [cpu(line(block, "cpu_" + t)) for t in ("start", "end")]
        quota = max(throttle(start[t], end[t])["period_pct"] for t in start)
        values = (n / seconds, *tails, (lookup + commits + history) / n,
                  wait * (lookup - 2 * k) / (10 * vus * seconds), pressure["cpu_some"],
                  pressure["io_full"], pressure["memory_full"], quota)
        print(f"|{i}{arm}|{vus}|{n}|{k}|{lookup}|" + "".join(f"{x:.2f}|" for x in values))
    print("Totals", total, events, events + 2 * total)
    for i in (2, 6, 10):
        for a, b in ((i, i + 1), (i + 3, i + 2)):
            gain, passed = pair(stages[a], stages[b])
            print(f"{a} vs {b} {gain:+.2f}% pass={passed}")


if __name__ == "__main__":
    report(Path(sys.argv[1]).read_text())
