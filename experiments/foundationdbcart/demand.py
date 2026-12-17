"""Score local wake hints separately from retrospective queue labels."""
from base64 import urlsafe_b64decode
from collections import Counter, defaultdict, deque
import json
from pathlib import Path
import sys

import event_timing as event
import subscriber


RULES = ("any", "run2", "run4", "diff2", "diff4", "old", "diffOld", "early5")


def predictions(rows):
    """Consume only (return time, selected lane or None, oldest age)."""
    recent = deque(maxlen=4)
    streak = 0
    for at, lane, age in rows:
        rules = set()
        if lane is None:
            recent.clear()
            streak = 0
        else:
            recent.append(lane)
            streak += 1
            rules.add("any")
            for n in (2, 4):
                if len(recent) >= n:
                    rules.add(f"run{n}")
                    if len(set(list(recent)[-n:])) == n:
                        rules.add(f"diff{n}")
            if "diff2" in rules:
                rules.update(f"early{n}" for n in range(3, 8) if streak <= n)
            if age >= 30_000_000:
                rules.add("old")
                if "diff2" in rules:
                    rules.add("diffOld")
        yield at, lane, rules


def opportunities(calls, spans):
    """Label serial decisions with other lanes in [commit, Pull entry)."""
    edges = sorted((t, lane, delta) for a, b, lane in spans if a < b
                   for t, delta in ((a, 1), (b, -1)))
    pending = Counter()
    i = 0
    for at, lane, rules in calls:
        while i < len(edges) and edges[i][0] <= at:
            _, j, delta = edges[i]
            pending[j] += delta
            if not pending[j]:
                del pending[j]
            i += 1
        if lane is not None:
            yield at, lane, rules, len(pending) - int(lane in pending)


def observed(calls, secondary):
    """Join actual worker 1 starts to the last strictly earlier worker 0 return."""
    i = 0
    rules = set()
    for at, hit in secondary:
        while i < len(calls) and calls[i][0] < at:
            rules = calls[i][2]
            i += 1
        yield rules, hit


def lane(pos):
    return int(urlsafe_b64decode(pos.split(".")[-1]+"==").split(b":")[0])


def serial(ok, name, calls, candidates):
    def span(row):
        return row["commit"], row["batch"+name][0], lane(row["pos"])

    tail, _ = event.split_tail([(r["lag"+name], k) for k, r in ok.items()
                                if 1024 <= r["slot"] < 2048])
    slow = [span(ok[k]) for _, k in tail]
    rows = list(opportunities(calls, map(span, ok.values())))
    total = sum(n >= 2 for _, _, _, n in rows)
    # Check whether an earlier signal in the same uninterrupted run
    # could have started a helper before the event arrived.
    last_empty = 0
    last_hint = 0
    history = []
    for at, j, rules in calls:
        if j is None:
            last_empty = at
        if "early5" in rules:
            last_hint = at
        history.append((at, last_empty, last_hint))
    for a, b, k in slow:
        _, empty, hint = max((v for v in history if v[0] < b), default=(0, 0, 0))
        print("TAIL", name, k, b-a, hint-a if hint > empty else "none")
    for rule in candidates:
        selected = [(t, j, n) for t, j, rules, n in rows if rule in rules]
        count = len(selected)
        one = sum(n >= 1 for _, _, n in selected)
        two = sum(n >= 2 for _, _, n in selected)
        covered = sum(any(a <= t < b and j != k for t, j, _ in selected)
                      for a, b, k in slow)
        passed = (count > 0 and total > 0 and 10*one >= 9*count and
                  4*two >= 3*count and 2*two >= total and 2*covered >= len(slow))
        print("SERIAL", name, rule, count, one, two, total, covered, len(slow), passed)
        yield rule, passed


def parallel(calls, secondary, name):
    rows = list(observed(calls, secondary))
    for rule in ("all", *RULES):
        hits = [hit for rules, hit in rows if rule == "all" or rule in rules]
        resumed = [hit for i, (rules, hit) in enumerate(rows)
                   if i and not rows[i-1][1] and (rule == "all" or rule in rules)]
        print("SECOND", name, rule, sum(hits), len(hits)-sum(hits),
              sum(resumed), len(resumed)-sum(resumed))


def score(lines, width, candidates):
    arm = [json.loads(s[4:]) for s in lines if s.startswith("ARM ")][-1]
    events, = [json.loads(s[7:]) for s in lines if s.startswith("EVENTS ")]
    samples, = [json.loads(s[6:]) for s in lines if s.startswith("POLLS ")]
    rejected = []
    ok = event.validate(events, arm, rejected)
    if rejected:
        print("REJECT clock", len(rejected), sorted(rejected))
    for name in "01":
        key = event.ARM+name
        subscriber.timelines(ok, samples, name, width, arm["Names"][key])
        batches = defaultdict(list)
        for r in ok.values():
            batches[r["batch"+name]].append(r)
        oldest = {}
        for group in batches.values():
            stamp = min(r["recorded"] for r in group)
            oldest.update((r["pos"], stamp) for r in group)
        primary, secondary = [], []
        for worker, sub, pos, start, returned, *_ in samples:
            if sub != key:
                continue
            if worker:
                secondary.append((start, bool(pos)))
            elif pos:
                primary.append((returned, lane(pos), returned-oldest[pos]))
            else:
                primary.append((returned, None, 0))
        calls = list(predictions(primary))
        if width == 1:
            yield from serial(ok, name, calls, candidates)
        else:
            parallel(calls, secondary, name)


def campaign(path, split):
    lines = path.read_text().splitlines()
    edges = [i for i, s in enumerate(lines) if s.startswith("GROUP ")]
    assert ["".join(lines[i].split()[1:]) for i in edges] == event.order()
    assert lines[-1] == "COMPLETE" and split in ("development", "validation")
    passes = Counter()
    candidates = RULES
    if split == "development":
        candidates += ("early3", "early4", "early6", "early7")
    for i, (cell, a, b) in enumerate(zip(event.order(), edges, edges[1:]+[len(lines)]), 1):
        if (i <= 8) != (split == "development"):
            continue
        trial = lines[a:b]
        width = int(cell[1])+1
        assert [s for s in trial if s.startswith("REPLICAS ")] == [f"REPLICAS {width}"]
        print("TRIAL", i, cell)
        passes.update(rule for rule, passed in score(trial, width, candidates) if passed)
    for rule in candidates:
        print("PASS", split, rule, passes[rule], "of 8")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    campaign(Path(sys.argv[1]), sys.argv[2])
