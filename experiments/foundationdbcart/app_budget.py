"""Account for serial cart calls from saved counters only."""

import csv
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

APP = ("CreateCart", "AddItem", "GetCart", "GetTotals")
OPS = APP + ("LookupDecision", "CommitDecision", "ReadHistory")
RAW = Path(__file__).parent / "raw"


@dataclass
class Budget:
    adds: int
    seconds: int
    vus: int
    counts: list[int]
    ms: list[float]

    @property
    def cycle(self):
        return self.vus * self.seconds * 1000 / self.adds

    @property
    def means(self):
        return [t / n for t, n in zip(self.ms, self.counts, strict=True)]

    @property
    def costs(self):
        return [t / self.adds for t in self.ms]

    @property
    def parts(self):
        if len(self.ms) == 2:  # Local Transact callback and residual.
            return self.costs + [self.cycle - sum(self.costs)]
        app = sum(self.costs[:4])
        rpc = self.costs[4:]
        return rpc + [app - sum(rpc), self.cycle - app]


def pool(rows):
    vus, = {r.vus for r in rows}

    def sums(key):
        return list(map(sum, zip(*(getattr(r, key) for r in rows), strict=True)))

    return Budget(sum(r.adds for r in rows), sum(r.seconds for r in rows),
                  vus, sums("counts"), sums("ms"))


def require(ok):
    if not ok:
        raise ValueError("Unexpected stage, check, audit or counter")


def check(summary, count):
    require(re.findall(r"^checks: (\d+) passed, (\d+) failed$", summary, re.M)
            == [(str(count), "0")])


def measure(row):
    def delta(op, key):
        layer = "apps" if op in APP else "rpc"
        values = [a.get(op, {}).get(key, 0) - b.get(op, {}).get(key, 0)
                  for a, b in zip(row["after"][layer], row["before"][layer], strict=True)]
        require(min(values) >= 0)
        return sum(values)

    counts = [delta(op, "Calls") for op in OPS]
    n = row["adds"]
    writes = n + counts[0]
    history = 2 * n + (writes if row["version"] == "base" else 0)
    require(counts[1:] == [n, n, n, writes, writes, history])
    return Budget(n, row["seconds"], row["vus"], counts,
                  [delta(op, "Nanoseconds") / 1e6 for op in OPS])


def series(root):
    records = list(map(json.loads, (root / "series.jsonl").read_text().splitlines()))
    require(len(records) == 24)
    with (root / "metrics.csv").open() as file:
        metrics = list(csv.DictReader(file))
    result = {}
    for i, row in enumerate(records):
        arm, stage = divmod(i, 6)
        name = f"r{arm}"
        if not stage:
            total = events = 0
        require((row["label"], row["version"], row["db"], row["gateways"],
                 row["vus"], row["seconds"]) ==
                (name, "tuned" if arm else "base", 3 if arm == 3 else 4,
                 1 if arm == 2 else 2, (128, 128, 256, 32, 256, 128)[stage],
                 60 if stage else 40))
        p = measure(row)
        total += p.adds
        events += p.counts[5]
        check(row["k6"], sum(p.counts[:4]))
        require(list(map(int, row["audit"].split("|"))) ==
                [events, total, total, 0, events])
        require(row["after"]["progress"] == events ==
                sum(c["events"] for c in row["after"]["counters"]))
        if not stage:
            continue
        key = f"{name}-{p.vus}-{stage}"
        result.setdefault((name, p.vus), []).append(p)
        generator, = [h for h in metrics
                      if h["i"] == key and h["host"].startswith("k6-")]
        kb = float(generator["net"]) * 1000 * p.seconds / p.adds
        peak = max(sum(c["events"] for c in s["counters"]) - s["progress"]
                   for s in row["samples"])
        print(key, p.adds, "k6%", generator["busy"], "kB/add", round(kb, 2),
              "peak gap", peak,
              "cycle and parts", fmt([p.cycle, *p.parts]))
    return {k: pool(v) for k, v in result.items()}


def schedule(name):
    levels = {
        "read-pages": (32, 128, 256),
        "future-history": (32, 32, 128, 256, 32, 32),
        "future-fresh": (32, 32),
        "local-app": (32, 32, 128, 256, 256, 256, 256, 128, 32),
    }
    return [(320 if name == "local-app" and i in (4, 5) else 160, v)
            for i, v in enumerate(levels[name])]


def read_bound(p):
    # E[min(X, Y)] cannot exceed either marginal mean.
    return min(p.costs[2:4])


def local(name):
    return local_rows(name, (RAW / (name + ".log")).read_text())[1:]


def local_rows(name, text):
    rows = []
    total = events = 0
    blocks = ("\n" + text).split("\nstage ")[1:]
    require(len(blocks) == len(schedule(name)))
    for i, block in enumerate(blocks):
        stage, idle, vus, seconds = map(int, block.splitlines()[0].split())
        require((idle, vus) == schedule(name)[i])
        require(stage == i and seconds == (30 if i else 10))
        audit = re.search(r"^(\d+)\|(\d+)\|(\d+)\|[^| \n]+\|[^| \n]+\|0$", block, re.M)
        require(audit and audit[2] == audit[3])
        n, writes = int(audit[2]) - total, int(audit[1]) - events
        events, total = int(audit[1]), int(audit[2])
        require(f" progress {events} count/adds/" in block)
        check(block, writes + 2 * n)
        phases = json.loads(re.search(r"^window (.+)$", block, re.M)[1])["commit"]
        require(all(phases[k]["N"] == writes for k in ("callback", "residual", "total")))
        rows.append(Budget(n, seconds, vus, [writes] * 2,
                           [writes * phases[k]["Mean"] / 1000
                            for k in ("callback", "residual")]))
    return rows


def shares(a, b):
    change = sum(b) - sum(a)
    if not change:
        return None
    return [100 * (y - x) / change for x, y in zip(a, b, strict=True)]


def fmt(numbers):
    return " ".join(f"{x:.3f}" for x in numbers)


def compare(label, a, b):
    def diff(x, y):
        return fmt([v - u for u, v in zip(x, y, strict=True)])

    print(label, "delta", fmt([b.cycle - a.cycle]), diff(a.parts, b.parts),
          "%", fmt(shares(a.parts, b.parts) or []))
    if len(a.ms) == len(OPS):
        print("  App delta", diff(a.costs[:4], b.costs[:4]),
              "%", fmt((shares(a.costs[:4] + a.parts[-1:],
                               b.costs[:4] + b.parts[-1:]) or [])[:4]))


def main(root):
    if root:
        data = series(root)
        print("Operations", *OPS)
        for key, p in data.items():
            print(*key, p.adds, "counts", *p.counts, "means", fmt(p.means),
                  "cycle and parts", fmt([p.cycle, *p.parts]),
                  "read overlap bound", fmt([read_bound(p)]))
        for arm in ("r0", "r1", "r2", "r3"):
            compare(arm, data[arm, 128], data[arm, 256])
        for v in (32, 128, 256):
            for arm in ("r0", "r2", "r3"):
                compare(f"{arm}->r1 {v}", data[arm, v], data["r1", v])
    h, f, l = [local(name) for name in ("future-history", "future-fresh", "local-app")]
    for name, rows in (("history", h), ("fresh", f), ("local", l)):
        for i, p in enumerate(rows, 1):
            print(name, i, p.vus, p.adds, p.counts[0], "means", fmt(p.means),
                  "cycle and parts", fmt([p.cycle, *p.parts]))
    for name, a, b in (("history load", h[1], h[2]), ("return", h[0], h[3]),
                       ("pause", h[0], h[4]), ("fresh", h[0], f[0]),
                       ("local load", l[1], l[2]), ("local return", l[0], l[7]),
                       ("idle", pool([l[2], l[5]]), pool(l[3:5]))):
        compare(name, a, b)


if __name__ == "__main__":
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else None)
