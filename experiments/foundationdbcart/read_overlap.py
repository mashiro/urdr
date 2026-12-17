"""Paired read accounting for the saved, pressure-stopped #47 run."""
from dataclasses import dataclass
import argparse
import json
from pathlib import Path
from statistics import median

import event_timing as event
from first_attempt import decode, plan, slow
from first_report import phase, stopped


@dataclass(frozen=True)
class Read:
    slot: int
    elapsed: int
    lookup: int
    history: int
    lookup_edges: int
    history_edges: int

    def values(self):
        return (self.lookup+self.lookup_edges, self.history+self.history_edges,
                self.lookup, self.history, self.lookup_edges, self.history_edges)

    def adjusted(self):
        left, right, *_ = self.values()
        return (self.elapsed, self.elapsed-min(left, right),
                self.elapsed-min(self.lookup, self.history))


def reads(slot, spans):
    out, lookup, back, _, send, history, reply = spans[3:10]
    return Read(slot, sum(spans), lookup, history, out+back, send+reply)


def quantile(values, p):
    ordered = sorted(values)
    return ordered[(len(ordered)*p+99)//100-1]


def counts(pairs, limits):
    result = [0]*4
    for left, right in pairs:
        result[2*(left <= limits[0]) + (right <= limits[1])] += 1
    return result


def rank(rows, mode):
    durations = [(r.adjusted()[mode], r.slot) for r in rows]
    tail, _ = slow(durations)
    ordered = sorted(durations, key=lambda pair: (-pair[0], pair[1]))
    p99, slot = ordered[len(rows)//100]
    return quantile((ns for ns, _ in durations), 95), p99, slot, {i for _, i in tail}


def intersection(a, b):
    return max(0, min(a[1], b[1])-max(a[0], b[0]))


def analyze(rows, intervals, all_ids):
    tail_ids = rank(rows, 0)[3]
    tail = [r for r in rows if r.slot in tail_ids]
    normal = [r.values() for r in rows if r.slot not in tail_ids]
    columns = list(zip(*normal, strict=True))
    centers = [median(col) for col in columns]
    print("NORMAL", len(normal), *centers)
    for p in (95, 99):
        for i, kind in enumerate(("rpc", "method", "edges")):
            pair = slice(i*2, i*2+2)
            limits = [quantile(col, p) for col in columns[pair]]
            print("JOINT", p, kind, *limits,
                  *counts((r.values()[pair] for r in tail), limits),
                  *counts((v[pair] for v in normal), limits))
    left = max(rows, key=lambda r: (r.lookup, -r.slot))
    right = max(rows, key=lambda r: (r.history, -r.slot))
    shared = intersection(intervals[left.slot][0], intervals[right.slot][1])
    print("MAX_METHOD", left.slot, left.lookup, right.slot, right.history, shared)
    if all_ids:
        for r in sorted(rows, key=lambda r: r.slot):
            print("ID", r.slot, *r.adjusted(), *r.values(),
                  *(v-m for v, m in zip(r.values(), centers, strict=True)))
    wins = 0
    for r in sorted(tail, key=lambda r: (-r.elapsed, r.slot)):
        excess = [v-m for v, m in zip(r.values(), centers, strict=True)]
        wins += sum(excess[2:4]) > sum(excess[4:])
        print("SLOW", r.slot, *r.adjusted(), *r.values(), *excess)
    print("METHOD_DOMINANT", wins, len(tail))
    for i, kind in enumerate(("observed", "rpc", "method")):
        p95, p99, slot, ids = rank(rows, i)
        if not i:
            baseline = p99
        print("RANK", kind, p95, p99, slot, len(ids-tail_ids),
              round(100*(baseline-p99)/baseline, 3))
        print("SAVING", kind, *(quantile((r.elapsed-r.adjusted()[i] for r in rows), p)
                                for p in (50, 95, 99)))


def campaign(path, all_ids=False):
    stopped(path.with_suffix(".monitor").read_text().splitlines())
    _, *runs = path.read_text().split("\nGROUP ")
    assert len(runs) == 6 and "START " not in runs[-1]
    traced = []
    for body, (token, on) in zip(runs[:-1], plan()[:5], strict=True):
        lines = body.splitlines()
        assert lines[0].replace(" ", "") == token and "PASS" in lines
        assert lines[1] == "BINARY "+("probed" if on else "test")
        if not on:
            assert not any(line.startswith("FIRST ") for line in lines)
            continue
        traced.append(token)
        [arm] = [a for line in lines if line.startswith("ARM ")
                 if (a := json.loads(line[4:]))["ID"] == event.ARM]
        [raw] = [json.loads(line[7:]) for line in lines if line.startswith("EVENTS ")]
        [marks] = [json.loads(line[6:]) for line in lines if line.startswith("FIRST ")]
        ok = event.validate(raw, arm)
        assert ok.keys() == marks.keys()
        intervals = {}
        clean = {"H": [], "U": []}
        for key, row in ok.items():
            spans, _ = decode(marks[key], row)
            if not row["retries"]:
                slot = row["slot"]
                times = {m["Tag"]: m["T"][0] for m in marks[key]}
                intervals[slot] = [(times[k+"1"], times[k+"2"]) for k in "LH"]
                clean[phase(slot)].append(reads(slot, spans))
        for tag, rows in clean.items():
            print("CELL", token, tag, len(rows))
            analyze(rows, intervals, all_ids)
    assert traced == ["F0", "F1"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all-ids", action="store_true")
    campaign(Path("raw/profile-firsttime.log"), parser.parse_args().all_ids)
