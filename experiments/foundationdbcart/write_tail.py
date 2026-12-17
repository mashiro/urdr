"""Offline accounting for scored writes. Run from foundationdbcart."""
from collections import Counter, defaultdict
from dataclasses import dataclass
import json
from pathlib import Path
from statistics import median

import event_timing as event


@dataclass(frozen=True)
class Write:
    slot: int
    ns: int
    retries: int
    parts: tuple
    failed: int = 0

    @property
    def first(self):
        return self.parts[2] + self.parts[3]

    @property
    def extra(self):
        return self.parts[4] + self.parts[5]


def measure(row, raw):
    dispatch, pre, failed, gaps, prep, wait, response = row["write"]
    _, start, submit, end, *_ = next(r for r in raw if r[0] == "tx")
    later = failed + prep + wait - (end - start)
    parts = dispatch, pre, submit-start, end-submit, gaps, later, response
    assert later >= 0 and sum(parts) == row["elapsed"] + row["skew"]
    return Write(row["slot"], row["elapsed"], row["retries"], parts, failed)


def split(rows):
    ranked = sorted(rows, key=lambda r: (-r.ns, r.slot))
    k = (len(rows)+99)//100
    return ranked[:k], ranked[k:]


def p99(values):
    return sorted(values)[-(len(values)//100+1)]//1000


def crossings(rows, threshold):
    above = [r for r in rows if r.ns//1000 > threshold]
    cross = [r for r in above if (r.ns-r.extra)//1000 <= threshold]
    need = max(0, len(above)-len(rows)//100)
    # Any one crossing has the same rank effect above the threshold.
    one = cross[0] if cross and need else None
    return len(above), len(cross), need, p99([r.ns-(r.extra if r is one else 0) for r in rows])


def blocks(source, number):
    if source == "wake":
        return [(0, 1), (0, 2), (0, 3), (2, 3)]
    if source == "pullpair" and number in (2, 4, 5, 7):
        return [(2, 3)]
    return [(0, 1)]


def shares(rows):
    total = sum(r.ns for r in rows)
    retry = sum(bool(r.retries) for r in rows)
    extra = sum(r.extra for r in rows)
    first = sum(r.first for r in rows)
    return (100*retry/len(rows), 100*extra/total, 100*first/total,
            100*sum(r.parts[1] for r in rows)/total)


def cohort(tag, rows):
    total = sum(r.ns for r in rows)
    retry = sum(bool(r.retries) for r in rows)
    components = [round(100*sum(v)/total, 2) for v in zip(*(r.parts for r in rows))]
    print("PART", tag, len(rows), retry, sum(r.retries for r in rows),
          *(round(v, 2) for v in shares(rows)[:3]), *components, median(r.ns for r in rows)/1000,
          sorted(Counter(r.retries for r in rows).items()))


def describe(tag, rows):
    tail, body = split(rows)
    for label, group in (("tail", tail), ("body", body)):
        cohort(tag+":"+label, group)
        clean = [r for r in group if not r.retries]
        if clean:
            cohort(tag+":"+label+"0", clean)
    values = [
        p99([r.ns for r in rows]),
        p99([r.ns-r.extra for r in rows]),
        p99([r.ns-r.first for r in rows]),
        p99([r.ns for r in rows if not r.retries]),
        p99([r.ns-r.parts[1] for r in rows]),
        p99([r.ns-r.failed-r.parts[4] for r in rows]),
        p99([r.ns-r.first-r.extra for r in rows]),
    ]
    print("P99", tag, *values)
    return values


def read(source):
    path = Path("raw/profile-"+source+".log")
    runs = path.read_text().split("\nGROUP ")[1:]
    for i, run in enumerate(runs, 1):
        lines = run.splitlines()
        template, code = lines[0].split()
        tag = f"{source}:{i}:{template}{code}"
        if "PASS" not in lines:
            assert source in ("event", "event-repeat") and i == len(runs)
            print("UNFINISHED", tag)
            continue
        arm, = [a for s in lines if s.startswith("ARM ")
                if (a := json.loads(s[4:]))["ID"] == event.ARM]
        assert arm["Slots"] == 3072 and not arm["Errors"] and not arm["Other"]
        assert arm["Attempts"] == arm["OK"] + arm["Conflicts"]
        print("ARM", tag, arm["OK"], arm["SkippedLate"], arm["SkippedBusy"],
              arm["Conflicts"], arm["ScheduledUS"][1])
        traces = [s[7:] for s in lines if s.startswith("EVENTS ")]
        groups = {}
        if traces:
            trace, = traces
            raw = json.loads(trace)
            early = []
            ok = event.validate(raw, arm, early)
            rows = [measure(row, raw[key]) for key, row in ok.items()]
            print("CLOCK", tag, len(early), max(abs(r["skew"]) for r in ok.values()))
            for phase in ("A", "H", "U"):
                subset = [r for r in rows if phase == "A" or
                          (1024 <= r.slot < 2048) == (phase == "U")]
                print("COUNTS", tag, phase, len(subset), sum(bool(r.retries) for r in subset),
                      sum(r.retries for r in subset))
                groups[phase] = (describe(tag+":"+phase, subset), subset)
            assert groups["A"][0][0] == arm["ScheduledUS"][1]
        else:
            assert source in ("event", "rotation") and code == "0"
        yield i, template, int(code), arm["ScheduledUS"][1], groups


def analyze(source):
    cells = defaultdict(list)
    stats = defaultdict(list)
    by_cell = defaultdict(list)
    by_mode = defaultdict(list)
    block = {}
    size = 4 if source == "wake" else 2
    for i, template, mode, value, groups in read(source):
        cells[template+str(mode)].append(value)
        by_mode[mode].append(value)
        for phase, (_, rows) in groups.items():
            for label, group in zip(("tail", "body"), split(rows)):
                values = shares(group)
                stats[phase, label].append(values)
                by_cell[template+str(mode), phase, label].append(values)
                clean = [r for r in group if not r.retries]
                if clean:
                    stats[phase, label+"0"].append(shares(clean))
        block[mode] = (template, value, groups)
        if i % size:
            continue
        for a, b in blocks(source, i//size):
            base, old, left = block[a]
            test, new, right = block[b]
            assert base == test
            tag = f"{source}:{i//size}:{base}:{a}{b}"
            print("PAIR", tag, old, new, new-old)
            for phase, (before, _) in left.items():
                after, rows = right[phase]
                print("DELTA", tag, phase, *(y-x for x, y in zip(before, after)),
                      *crossings(rows, before[0]),
                      sum(r.ns//1000 > before[0] and not r.retries for r in rows))
        block.clear()
    for key, groups in sorted(stats.items()):
        print("SUMMARY", source, *key, len(groups),
              *(sum(x > 50 for x in col) for col in zip(*groups)),
              *(round(median(col), 2) for col in zip(*groups)))
    for key, groups in sorted(by_cell.items()):
        print("STRATUM", source, *key, len(groups),
              *(round(median(col), 2) for col in zip(*groups)))
    for mode, values in sorted(by_mode.items()):
        print("MODE", source, mode, median(values))
    if source == "pullpair":
        for mode in (0, 1):
            print("BOTH", mode, median(by_mode[mode]+by_mode[mode+2]))
    for cell, values in sorted(cells.items()):
        print("CELL", source, cell, min(values), median(values), max(values), values)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    for source in ("event", "event-repeat", "rotation", "subscriber", "lanes", "wake", "pullpair"):
        analyze(source)
