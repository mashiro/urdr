"""Audit first-attempt runs and print paired diagnostic comparisons."""
from collections import Counter, defaultdict
import json
from pathlib import Path
from statistics import mean, median
import sys

import event_timing as event
from first_attempt import NAMES, decode, plan, slow
import history
import pull_pair
import settled
import variance
from write_tail import p99


def phase(slot):
    return "U" if 1024 <= slot < 2048 else "H"


def describe(label, group):
    elapsed = mean(r[0] for r in group)
    cols = [mean(col) for col in zip(*(r[2] for r in group), strict=True)]
    print("MEAN", label, len(group), *(round(x/1000, 3) for x in [elapsed, *cols]))
    return elapsed, cols


def analyze(raw, arm, trace):
    early = []
    ok = event.validate(raw, arm, early)
    print("EARLY", len(early), min((v for _, v in early), default=0))
    if trace is not None:
        assert trace.keys() == ok.keys()
        assert len({trace[k][-1]["T"][0]-7812500*r["slot"] for k, r in ok.items()}) == 1
    result = {}
    for tag in "HU":
        subset = {k: r for k, r in ok.items() if phase(r["slot"]) == tag}
        clean, retries = [], []
        flags = Counter()
        for k, r in subset.items():
            spans = []
            if trace is not None:
                spans, pending = decode(trace[k], r)
                flags.update(pending)
            cohort = retries if r["retries"] else clean
            cohort.append((r["elapsed"], r["slot"], spans))
        tail, body = slow(clean)
        cutoff = p99([r[0] for r in clean])
        print("PHASE99", tag, len(subset), len(clean), len(retries),
              sum(r["retries"] for r in subset.values()),
              p99([r["elapsed"] for r in subset.values()]), cutoff,
              "immediate", flags[0], "pending", flags[1])
        result[tag] = [cutoff]
        if trace is None:
            continue
        a, t = describe(tag+"slow", tail)
        b, u = describe(tag+"normal", body)
        if retries:
            describe(tag+"retry", retries)
        ready = (t[15]-u[15])/(a-b)
        print("READY", tag, round(ready, 5), ready > .5)
        result[tag].extend([sum(t[2:13])/1000, sum(t[14:18])/1000])
    return ok, result


def check(trial, token, on, seed):
    lines = trial.splitlines()
    assert lines[0].replace(" ", "") == token
    assert lines[1] == "BINARY "+("probed" if on else "test")
    width = int(token[1]) % 2 + 1
    assert f"PAIR_MODE {width}" in lines
    settled.verify_status(lines, 50)
    settled.timing(lines, 50)
    metrics, cpu = history.process(lines, token[0], seed)

    def read(prefix):
        [data] = [line.removeprefix(prefix) for line in lines if line.startswith(prefix)]
        return json.loads(data)

    arm, = [a for line in lines if line.startswith("ARM ")
            if (a := json.loads(line[4:]))["ID"] == event.ARM]
    assert sum(line.startswith("FIRST ") for line in lines) == int(on)
    ok, result = analyze(read("EVENTS "), arm, read("FIRST ") if on else None)
    idle = read("PAIR_IDLE "), read("PAIR_END ")
    polls = read("POLLS ")
    for name in "01":
        pull_pair.account(ok, name, arm["Names"][event.ARM+name], width,
                          int(token[1]) >= 2, polls, idle)
    before, after = [[int(x) for x in line.split()[3:]] for stage in ("before", "after")
                     for line in lines if line.startswith(f"STATE {event.ARM} {stage} ")]
    process = history.cpu(before, after)[1]
    return result, metrics, [process, *metrics[1:3], cpu]


def compare(rows):
    overhead = defaultdict(list)
    groups = defaultdict(list)
    for i in range(0, len(rows), 4):
        block = rows[i:i+4]
        for token, on, (_, metrics, _) in block:
            groups[token, on].append(metrics)
        for token in sorted({r[0] for r in block}):
            off, probe = [r[2][2] for r in sorted(block) if r[0] == token]
            ratios = [b/a for a, b in zip(off, probe, strict=True)]
            overhead[token].append(ratios)
            print("COST", i//4+1, token, *off, *probe, *(round(r, 4) for r in ratios))
        for on in (False, True):
            base, pair = [r[2] for r in sorted(block) if r[1] == on]
            for tag in "HU":
                delta = [b-a for a, b in zip(base[0][tag], pair[0][tag], strict=True)]
                print("DELTA", i//4+1, int(on), tag, pair[1][2]-base[1][2],
                      *(round(d, 3) for d in delta), all(d > 0 for d in delta))
    for token, rows in overhead.items():
        if len(rows) < 2:
            print("FLAG", token, "insufficient repeats")
            continue
        print("FLAG", token, *(min(col) > 1.05 for col in zip(*rows)))
    print("MEDIAN_COST", *(round(median(col), 4) for col in
                           zip(*(r for group in overhead.values() for r in group))))
    for (token, on), group in groups.items():
        print("STABLE", token, int(on), variance.stable(group, 3072),
              *(round(max(c)/min(c), 3) for c in zip(*group)))


def stopped(lines):
    stamp, host, free, available, pressure = lines[-5:]
    assert stamp.endswith("Z") and pressure.startswith("avg10=")
    assert float(pressure.split("=")[1]) >= 5
    print("PRESSURE STOP", stamp, host, free, available, pressure)
    return lines[:-5]


def campaign(path, partial=False):
    text = path.read_text()
    monitor = path.with_suffix(".monitor").read_text().splitlines()
    seed, *runs = text.split("\nGROUP ")
    order = plan()
    if partial:
        assert not text.rstrip().endswith("COMPLETE")
        monitor = stopped(monitor)
        unfinished = runs.pop()
        token, on = order[len(runs)]
        assert unfinished.splitlines()[0].replace(" ", "") == token
        assert "STATE process new " in unfinished and "START " not in unfinished
        print("DIAGNOSTIC ONLY", len(runs), "complete, stopped before warm", token, on)
        order = order[:len(runs)]
        samples = settled.monitor(monitor)
        print("VM", len(samples), "max gap", max(b[0]-a[0] for a, b in zip(samples, samples[1:])))
        for line in text.splitlines():
            if line.startswith(("STATE process new ", "STATE process done ", "STATE a40003UF2 closed ")):
                assert samples[0][0] <= int(line.split()[3])/1e6 <= samples[-1][0]
    else:
        assert text.rstrip().endswith("COMPLETE")
        settled.coverage(path, text.splitlines())
    print("COMPLETE_SAMPLES", *variance.pressure(monitor))
    prior = history.process(seed.splitlines(), "seed", 0)
    rows = []
    print("FIELDS trial-cohort count elapsed", *NAMES)
    for n, (trial, (token, on)) in enumerate(zip(runs, order, strict=True), 1):
        print("TRIAL", n, token, int(on))
        rows.append((token, on, check(trial, token, on, prior)))
    paired = len(rows)//4*4
    if paired:
        compare(rows[:paired])
    print("UNPAIRED", len(rows)-paired)


if __name__ == "__main__":
    assert sys.argv[2:] in ([], ["--pressure-stop"])
    campaign(Path(sys.argv[1]), bool(sys.argv[2:]))
