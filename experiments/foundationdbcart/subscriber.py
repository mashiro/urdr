"""Account for wall time, preserving overlaps between two subscriber replicas."""
from base64 import urlsafe_b64decode
from bisect import bisect_left
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import median
import sys

import event_timing as event
import history
import settled
import variance


def partition(left, right, spans):
    edges = defaultdict(Counter)
    edges[left]
    edges[right]
    if right <= left:
        return {}
    for start, end, kind in spans:
        assert start <= end
        a, b = max(left, start), min(right, end)
        if a < b:
            edges[a][kind] += 1
            edges[b][kind] -= 1
    active = Counter()
    result = Counter()
    previous = left
    for at, changes in sorted(edges.items()):
        if at > previous:
            key = "+".join(sorted(+active)) or "gap"
            result[key] += at-previous
        active.update(changes)
        assert 0 <= sum(active.values()) <= 2
        previous = at
    assert sum(result.values()) == right-left
    return result


def account(ok, name, spans):
    spans.sort()
    prefix = []
    for _, end, _ in spans:
        prefix.append(max(prefix[-1] if prefix else 0, end))
    for row in ok.values():
        left = row["commit"]
        right = row["batch"+name][0]
        parts = partition(left, right, spans[bisect_left(prefix, left):bisect_left(spans, (right,))])
        row["prior"+name] = parts
        own = row[name]
        assert (own[0]+min(0, own[1])+sum(parts.values())+sum(own[2:])
                == row["batch"+name][-1]-row["recorded"])


def ordered(records):
    previous = {}
    lanes = {}
    seqs = Counter()
    for lane, seq, batch in sorted(records):
        seqs[lane] += 1
        assert seq == seqs[lane] and lanes.setdefault(batch, lane) == lane
        prior = previous.get(lane)
        if prior and prior != batch:
            # The next grant can race the prior ACK response, but its
            # successful Pull cannot finish before the prior ACK starts.
            assert prior[4] <= batch[1]
        previous[lane] = batch


def timelines(ok, samples, name, width, stats, layout=None, rejected_timers=None):
    records = []
    for row in ok.values():
        lane, seq = map(int, urlsafe_b64decode(row["pos"].split(".")[-1]+"==").split(b":"))
        if layout:
            assert lane == layout(row["slot"])
        elif 1024 <= row["slot"] < 2048:
            assert lane == row["slot"] % 64
        records.append((lane, seq, row["batch"+name]))
    ordered(records)
    batches = sorted({r["batch"+name] for r in ok.values()})
    assert len(batches) == stats["Acks"]
    spans = []
    for batch in batches:
        spans.extend(zip(batch, batch[1:], ("pull", "handoff", "sql", "handoff", "ack")))
    waits = []
    last = {}
    positions = {r["pos"]: r["batch"+name] for r in ok.values()}
    seen = set()
    for worker, subscriber, pos, start, returned, due, wake, expired in samples:
        if subscriber != event.ARM+name:
            continue
        assert 0 <= worker < width and last.get(worker, 0) <= start <= returned
        if pos:
            batch = positions[pos]
            assert start <= batch[0] <= batch[1] <= returned <= batch[2]
            assert batch not in seen
            seen.add(batch)
            last[worker] = batch[-1]
        else:
            assert due-returned == 30_000_000 and wake >= returned
            if expired:
                if wake < due:
                    assert rejected_timers is not None
                    rejected_timers.append((worker, returned, wake-due))
                waits.append(wake-due)
            spans.extend([(start, returned, "empty"),
                          (returned, min(due, wake), "wait"),
                          (min(due, wake), wake, "late")])
            last[worker] = wake
    assert seen == set(batches) and len(last) == width
    empty = sum(kind == "empty" for _, _, kind in spans)
    # A canceled final request may reach the gateway without returning a response.
    assert 0 <= stats["Empty"]-empty <= width
    print("POLLS", name, stats["Pulls"], stats["Empty"], empty,
          stats["Scans"], stats["Gets"], stats["Checked"], "oversleepUS",
          len(waits), median(waits)/1000, *event.tails(v//1000 for v in waits))
    account(ok, name, spans)


def cohort(ok, name, serial):
    uniform = {k: r for k, r in ok.items() if 1024 <= r["slot"] < 2048}
    slow, rest = event.split_tail([(r["lag"+name], k) for k, r in uniform.items()])
    p95, p99 = event.tails(lag for lag, _ in slow+rest)
    print("U", name, len(uniform), p95, p99)
    for label, rows in (("tail", slow), ("rest", rest)):
        parts = [uniform[k]["prior"+name] for _, k in rows]
        totals = Counter()
        for p in parts:
            totals.update(p)
        med = median(sum(p.values()) for p in parts)
        print("COHORT", name, label, len(rows), "preNS", med, "medianNS",
              {key: median(p.get(key, 0) for p in parts) for key in sorted(totals)},
              "totalNS", dict(sorted(totals.items())))
        if label == "tail":
            prior = med
            for lag, key in slow:
                row = uniform[key]
                print("TAIL", name, key, row["pos"], lag, row[name],
                      dict(sorted(row["prior"+name].items())))
            uncovered = sum(totals[k] for k in ("gap", "empty", "wait", "late"))
            print("WAIT_ONLY", name, totals["wait"], uncovered)
            lag = sum(sum(uniform[key][name]) for _, key in rows)
            service = sum(v for k, v in totals.items()
                          if {"pull", "ack"}.intersection(k.split("+")))
            mixed = sum(v for k, v in totals.items() if "+" in k)
            print("SHARE", name, "service/lag", round(service/lag, 5),
                  "mixed/pre", round(mixed/sum(totals.values()), 5),
                  "wait/uncovered" if serial else "parallel",
                  round(totals["wait"]/uncovered, 5) if serial and uncovered else "-")
    return prior, p95, p99


def campaign(path, observe=None):
    lines = path.read_text().splitlines()
    assert lines[1] == "100" and lines[-1] == "COMPLETE"
    print("GUARDS", *variance.pressure(path.with_suffix(".monitor").read_text().splitlines()))
    settled.coverage(path, lines)
    edges = [i for i, line in enumerate(lines) if line.startswith("GROUP ")]
    assert ["".join(lines[i].split()[1:]) for i in edges] == event.order()
    seed = history.process(lines[:edges[0]], "seed", 0)
    cells = defaultdict(list)
    pair = {}
    for i, (cell, start, end) in enumerate(zip(event.order(), edges, edges[1:]+[len(lines)]), 1):
        trial = lines[start:end]
        mode = int(cell[1])+1
        width = 1 if observe else mode
        assert [s for s in trial if s.startswith("REPLICAS ")] == [f"REPLICAS {width}"]
        print("TRIAL", i, cell)
        settled.verify_status(trial, settled.WARM)
        try:
            settled.timing(trial, settled.WARM)
        except ValueError as error:
            print("REJECT timing", i, error)
        event.idle(i, trial)
        metrics, cpu = history.process(trial, cell[0], seed)
        cells[cell].append(metrics)
        arm = [json.loads(s[4:]) for s in trial if s.startswith("ARM ")][-1]
        events, = [json.loads(s[7:]) for s in trial if s.startswith("EVENTS ")]
        samples, = [json.loads(s[6:]) for s in trial if s.startswith("POLLS ")]
        rejected = []
        ok = event.validate(events, arm, rejected)
        if rejected:
            print("REJECT clock", i, len(rejected), "slot/ns", sorted(rejected))
        result = [cpu, *metrics]
        for name in "01":
            stats = arm["Names"][event.ARM+name]
            timelines(ok, samples, name, width, stats)
            result.extend(cohort(ok, name, width == 1))
            result.extend([stats["Empty"], stats["Gets"]/len(ok)])
        if observe:
            observe(cell, trial, ok, samples, arm, cpu)
        pair[mode] = result
        if i % 2 == 0:
            print("PAIR", i//2, cell[0], *(round(y/x, 5) if x else None
                                          for x, y in zip(pair[1], pair[2])))
    for cell, rows in cells.items():
        print("STABLE", cell, variance.stable(rows, 3072),
              [(min(x), max(x)) for x in zip(*rows)])
    print("DIAGNOSTIC ONLY")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    campaign(Path(sys.argv[1]))
