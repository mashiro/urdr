"""Evaluate successful serial decisions without replaying a hypothetical helper."""
from collections import defaultdict
from functools import partial
import json
from pathlib import Path
from statistics import median
import sys

from demand import lane, opportunities
import event_timing as event
import subscriber


def join(rows, keys):
    index = {(s["Name"], s["Position"]): s for s in rows}
    assert len(rows) == len(index) == len(keys) and set(keys) == index.keys()
    return index


def score(calls, waits, slow, threshold):
    rows = list(opportunities(calls, waits))
    selected = [(at, j, n) for at, j, hints, n in rows if len(hints) >= threshold]
    following = [(j, hints, k) for (_, j, hints), (_, k, _) in zip(calls, calls[1:])
                 if len(hints) >= threshold]
    covered = sum(any(a <= t < b and j != k for t, j, _ in selected)
                  for a, b, k in slow)
    return (len(selected), sum(n >= 1 for _, _, n in selected),
            sum(n >= 2 for _, _, n in selected), sum(n >= 2 for *_, n in rows),
            covered, len(following),
            sum(k is not None and k != j for j, _, k in following),
            sum(k in hints for _, hints, k in following))


def percentiles(label, values):
    print(label, median(values), *event.tails(values), max(values))


def evaluate(ok, name, polls, index, stats, pooled):
    key = event.ARM+name
    positions = {r["pos"]: r["batch"+name] for r in ok.values()}
    calls, probes, age, since = [], [], [], []
    last_signal = None
    for _, sub, pos, entered, returned, *_ in polls:
        if sub != key:
            continue
        if last_signal is not None:
            pooled["next_entry"].append(entered-last_signal)
            last_signal = None
        if not pos:
            calls.append((returned, None, set()))
            continue
        s = index[key, pos]
        start, end = positions[pos][:2]
        assert start <= s["Issued"] <= s["Selected"] <= end <= returned
        assert 0 <= s["GetNS"] <= s["InspectNS"]
        assert 0 <= s["Pending"] <= s["Unknown"] <= s["Checked"] < 64
        other = s["Other"] or []
        assert len(set(other)) == len(other) <= s["Checked"]-s["Unknown"]
        assert lane(pos) not in other and all(0 <= j < 64 for j in other)
        probes.append(s)
        age.append(returned-s["Issued"])
        since.append(returned-s["Selected"])
        calls.append((returned, lane(pos), set(other)))
        pooled["get"].append(s["GetNS"])
        pooled["inspect"].append(s["InspectNS"])
        if len(other) >= 2:
            last_signal = returned
            pooled["signal_issue"].append(age[-1])
            pooled["signal_select"].append(since[-1])
    assert stats["Gets"] == 128*stats["Scans"]
    print("INSPECT", name, len(probes),
          *(sum(s[k] for s in probes) for k in ("Checked", "Unknown", "Pending", "GetNS", "InspectNS")))
    percentiles("GET_NS", [s["GetNS"] for s in probes])
    percentiles("INSPECT_NS", [s["InspectNS"] for s in probes])
    percentiles("ISSUE_NS", age)
    percentiles("SELECT_NS", since)
    waits = {k: (r["commit"], r["batch"+name][0], lane(r["pos"])) for k, r in ok.items()}
    for metric in ("lag", "pre"):
        tail, _ = event.split_tail([(r["lag"+name] if metric == "lag" else r[name][1], k)
                                    for k, r in ok.items() if 1024 <= r["slot"] < 2048])
        slow = [waits[k] for _, k in tail]
        for threshold in (1, 2):
            result = score(calls, waits.values(), slow, threshold)
            signals, one, two, total, covered, following, other, _ = result
            passed = (signals and total and following and 10*one >= 9*signals and
                      4*two >= 3*signals and 2*two >= total and
                      2*covered >= len(slow) and 10*other >= 9*following)
            exact = sum(any(a <= t < b and k in hints and len(hints) >= threshold
                            for t, _, hints in calls) for a, b, k in slow)
            print("SIGNAL", name, metric, threshold, len(slow), *result, exact, bool(passed))
        for _, k in tail:
            a, b, j = waits[k]
            leads = [b-t for t, selected, hints in calls if a <= t < b and selected != j and len(hints) >= 2]
            print("SLOW", name, metric, k, ok[k]["pos"], b-a, len(leads), max(leads, default=0))


def observe(pooled, cell, trial, ok, polls, arm, cpu):
    assert [s for s in trial if s.startswith("LANE_PROBE ")] == ["LANE_PROBE "+cell[1]]
    data = [json.loads(s[7:]) for s in trial if s.startswith("SPARES ")]
    assert len(data) == int(cell[1])
    if data:
        index = join(data[0], [(sub, pos) for _, sub, pos, *_ in polls if pos])
    print("COST", cell, cpu, arm["SkippedLate"], arm["SkippedBusy"], arm["Conflicts"],
          *arm["ScheduledUS"])
    for name in "01":
        stats = arm["Names"][event.ARM+name]
        assert stats["Gets"] == 128*stats["Scans"]
        print("DELIVERY", name, stats["Pulls"], stats["Empty"], stats["Gets"],
              stats["Checked"], *stats["PullUS"], *stats["AckUS"], *stats["LagUS"])
        if data:
            evaluate(ok, name, polls, index, stats, pooled)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    pooled = defaultdict(list)
    subscriber.campaign(Path(sys.argv[1]), partial(observe, pooled))
    for label, values in pooled.items():
        percentiles("POOLED_NS "+label+" "+str(len(values)), values)
