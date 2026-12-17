"""Replay fixed prefixes of successful #41 inspections on unchanged observations."""
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys

from demand import lane, opportunities
import event_timing as event
from lane_probe import join
import subscriber


DEV = (2, 4, 5, 7)
VALID = (10, 12, 13, 15)
CAPS = (8, 16, 24, 32, 48)
PERIOD = 8_000_000_000


def inspect_prefix(j, probe, cap):
    """Validate the complete log, then consume the prefix up to the second hit."""
    checked = probe["Checked"]
    assert 0 <= j < 64 and 0 <= checked < 64
    assert probe["Pending"] == probe["Unknown"] == 0
    other = probe["Other"]
    if other is None:
        other = []
    offsets = [(k-j) % 64 for k in other]
    assert all(0 <= k < 64 for k in other)
    assert all(a < b <= checked for a, b in zip([0]+offsets, offsets))
    if cap is None:
        return checked, other
    retained = []
    limit = min(cap, checked)
    for d, k in zip(offsets, other):
        if d > limit:
            break
        retained.append(k)
        if len(retained) == 2:
            return d, retained
    return limit, retained


def measure(calls, waits, slow, origin):
    counts = Counter(tails=len(slow))
    labels = iter(opportunities(calls, waits))
    signals = []
    bins = defaultdict(Counter)
    for i, (at, j, hints) in enumerate(calls):
        if j is None:
            continue
        _, _, _, n = next(labels)
        assert at >= origin
        phase = ("H1", "U", "H2", "drain")[min(3, (at-origin)//PERIOD)]
        bucket = bins[(at-origin)//1_000_000_000]
        bucket["opp"] += n >= 2
        bucket["caught"] += n >= 2 and len(hints) >= 2
        if len(hints) >= 2:
            counts["near" if (hints[1]-j) % 64 <= 8 else "far"] += 1
        counts["grants"] += 1
        counts[phase+"_grants"] += 1
        if n >= 2:
            counts["opportunities"] += 1
            counts[phase+"_opp"] += 1
        if len(hints) < 2:
            continue
        signals.append((at, j, hints))
        counts["signals"] += 1
        counts["one"] += n >= 1
        counts["two"] += n >= 2
        counts[phase+"_signals"] += 1
        counts[phase+"_two"] += n >= 2
        if i+1 < len(calls):
            k = calls[i+1][1]
            counts["following"] += 1
            counts["different"] += k is not None and k != j
            counts["match"] += k in hints
    for bucket in bins.values():
        if 1 <= bucket["opp"] <= 5:
            counts["sparse"] += 1
            counts["sparse_opp"] += bucket["opp"]
            counts["sparse_two"] += bucket["caught"]
            counts["sparse_missed"] += bucket["caught"] == 0
    for a, b, k in slow:
        leads = [h for t, j, h in signals if a <= t < b and j != k]
        counts["covered"] += bool(leads)
        counts["explicit"] += any(k in h for h in leads)
    return counts


def qualifies(c):
    s, f, o = c["signals"], c["following"], c["opportunities"]
    return (min(s, f, o, c["tails"]) > 0 and 10*c["one"] >= 9*s and
            4*c["two"] >= 3*s and 2*c["two"] >= o and
            2*c["covered"] >= c["tails"] and 10*c["different"] >= 9*f and
            10*c["match"] >= 9*f)


def choose(results):
    return min((cap for cap, passes in results.items()
                if len(passes) == 2*len(DEV) and all(passes)), default=None)


def evaluate(num, name, ok, polls, index, caps, totals, results):
    key = event.ARM+name
    origin = min(r["due"]-r["slot"]*7812500 for r in ok.values())
    waits = {k: (r["commit"], r["batch"+name][0], lane(r["pos"])) for k, r in ok.items()}
    tails = {}
    for metric in ("lag", "pre"):
        ranked, _ = event.split_tail([(r["lag"+name] if metric == "lag" else r[name][1], k)
                                      for k, r in ok.items() if 1024 <= r["slot"] < 2048])
        tails[metric] = [waits[k] for _, k in ranked]
    rows = [(at, lane(p) if p else None, index[key, p] if p else None)
            for _, sub, p, _, at, *_ in polls if sub == key]
    full = sum(s["Checked"] for _, _, s in rows if s)
    print("LANES", num, name, sorted({j for _, j, _ in rows if j is not None}),
          sorted({(s["Other"][1]-j) % 64 for _, j, s in rows
                  if s and len(s["Other"] or []) >= 2}))
    print("OBS", num, name, "empty", sum(j is None for _, j, _ in rows),
          "nonpositive", sum(a >= b for a, b, _ in waits.values()))
    for cap in (None, 63, *caps):
        label = {None: "full", 63: "stop"}.get(cap, cap)
        calls = []
        checks = 0
        changed_ns = 0
        for at, j, s in rows:
            cost, hints = inspect_prefix(j, s, cap) if s else (0, [])
            checks += cost
            if s and cost < s["Checked"]:
                changed_ns += s["InspectNS"]
            calls.append((at, j, hints))
        c = measure(calls, waits.values(), tails["lag"], origin)
        pre = measure(calls, waits.values(), tails["pre"], origin)
        assert c["tails"] == pre["tails"]
        passed = qualifies(c) and qualifies(pre)
        c.update(checks=checks, full=full, changed_ns=changed_ns,
                 pre=pre["covered"], named_pre=pre["explicit"],
                 detection=int(passed), passed=int(passed and 2*checks <= full))
        totals[label].update(c)
        if cap in caps:
            results[cap].append(bool(c["passed"]))
        print("PREFIX", num, name, label, json.dumps(c, sort_keys=True))
        if cap is None:
            baseline = calls
        else:
            assert all(h == old[:len(h)] for (_, _, h), (_, _, old) in zip(calls, baseline))
            if cap == 63:
                assert all((len(h) >= 2) == (len(old) >= 2)
                           for (_, _, h), (_, _, old) in zip(calls, baseline))
            for i, ((at, j, h), (_, _, old)) in enumerate(zip(calls, baseline)):
                if len(h) < 2 <= len(old):
                    print("FIRST_LOSS", num, name, label, at, j, h, old,
                          calls[i+1][1] if i+1 < len(calls) else "end")
                    break


def run(split):
    totals, results = defaultdict(Counter), defaultdict(list)
    trials = DEV if split == "development" else VALID
    caps = CAPS if split == "development" else (8,)
    seen = []

    def observe(cell, trial, ok, polls, arm, cpu):
        num = len(seen)+1
        seen.append(cell)
        assert [s for s in trial if s.startswith("LANE_PROBE ")] == ["LANE_PROBE "+cell[1]]
        assert (cell[1] == "1") == (num in DEV+VALID)
        if num not in trials:
            return
        data, = [json.loads(s[7:]) for s in trial if s.startswith("SPARES ")]
        index = join(data, [(sub, pos) for _, sub, pos, *_ in polls if pos])
        for name in "01":
            evaluate(num, name, ok, polls, index, caps, totals, results)

    subscriber.campaign(Path("raw/profile-lanes.log"), observe)
    for label, c in totals.items():
        print("TOTAL", split, label, json.dumps(c, sort_keys=True))
    if split == "development":
        print("CHOOSE", choose(results))


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] not in (["development"], ["validation"]):
        raise SystemExit("Run with assertions and development or validation")
    run(sys.argv[1])
