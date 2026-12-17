"""Verify one complete two-layout campaign with assertions enabled."""
from base64 import urlsafe_b64decode
from collections import defaultdict
from pathlib import Path
from statistics import median
import json
import sys

import event_timing as event
import history
import settled
import subscriber
import variance


def group(grants, width):
    calls = defaultdict(list)
    end = 0
    for batch in sorted(grants):
        assert end <= batch[2]
        siblings = calls[batch[:2]]
        if not siblings:
            assert end <= batch[0]
        siblings.append(batch)
        assert len(siblings) <= width
        end = batch[-1]
    return calls


def account(ok, name, stats, width, stride, polls, idle):
    batches = defaultdict(list)
    records = []
    for row in ok.values():
        lane, seq = map(int, urlsafe_b64decode(row["pos"].split(".")[-1]+"==").split(b":"))
        slot = row["slot"]
        if stride:
            expected = (slot*17+9) % 64 if 1024 <= slot < 2048 else (
                slot % 128 if slot >= 2048 and slot % 128 < 4 else 47)
        else:
            expected = slot % 64 if 1024 <= slot < 2048 else 0
        assert lane == expected
        batch = row["batch"+name]
        batches[batch].append((seq, row))
        records.append((lane, seq, batch))
    subscriber.ordered(records)
    calls = group(batches, width)
    assert len(calls) == stats["Pulls"]-stats["Empty"]
    assert len(batches) == stats["Acks"] == len(calls)+stats["Pairs"]
    assert stats["Gets"] == 128*stats["Scans"]
    assert all(sum(len(batches[b]) for b in sib) <= 32 for sib in calls.values())
    samples = [x for x in polls if x[1] == event.ARM+name]
    hits = [x for x in samples if x[2]]
    assert len(hits) == len(calls)
    assert 0 <= stats["Pulls"]-len(samples) <= 1
    uniform_calls = 0
    for (_, _, pos, start, returned, *_), (interval, sib) in zip(hits, calls.items()):
        anchor = min(batches[sib[0]])[1]
        assert anchor["pos"] == pos
        assert start <= interval[0] <= interval[1] <= returned <= sib[0][2]
        uniform_calls += 1024 <= anchor["slot"] < 2048
    early = sum(expired and wake < due for *_, due, wake, expired in samples)
    empty_idle = [x for x in samples if idle[0] <= x[3] < idle[1]]
    assert empty_idle and not any(x[2] for x in empty_idle)
    uniform = [(r["lag"+name], k, r) for k, r in ok.items() if 1024 <= r["slot"] < 2048]
    slow = sorted(uniform, reverse=True)[:(len(uniform)+99)//100]
    wait = median(max(0, r[name][1]) for _, _, r in slow)
    cold = [r["lag"+name] for r in ok.values() if r["slot"] >= 2048 and r["slot"] % 128 < 4] if stride else []
    print("DELIVERY", name, *(stats[k] for k in
          ("Calls", "Pulls", "Empty", "Pairs", "Acks", "Delivered", "Bytes", "Gets")),
          round(len(batches)/stats["Pulls"], 4), round(len(batches)/len(calls), 4),
          *stats["PullUS"], *event.tails((b[3]-b[2])//1000 for b in batches),
          *stats["AckUS"], *stats["LagUS"], "idle", len(empty_idle),
          "cold", len(cold), max(cold, default=0), "early", early)
    return [stats["Pulls"], uniform_calls, stats["Phases"][1]["LagUS"][0], wait,
            *stats["AckUS"]], early, len(cold)


def campaign(path):
    text = path.read_text()
    assert text.rstrip().endswith("COMPLETE")
    print("GUARDS", *variance.pressure(path.with_suffix(".monitor").read_text().splitlines()))
    settled.coverage(path, text.splitlines())
    seed, *runs = text.split("\nGROUP ")
    prior = history.process(seed.splitlines(), "seed", 0)
    expected = "F0 F1 R3 R2 R0 R1 F3 F2 F2 F3 R1 R0 R2 R3 F1 F0".split()
    assert len(runs) == len(expected)
    groups = defaultdict(list)
    for i, (trial, token) in enumerate(zip(runs, expected)):
        lines = trial.splitlines()
        assert lines[0].replace(" ", "") == token
        mode = int(token[1])
        width = mode % 2 + 1
        print("TRIAL", i+1, token)
        assert f"PAIR_MODE {width}" in lines
        settled.verify_status(lines, 50)
        settled.timing(lines, 50)
        metrics, cpu = history.process(lines, token[0], prior)
        groups[token].append(metrics)

        def one(prefix):
            [data] = [line.removeprefix(prefix) for line in lines if line.startswith(prefix)]
            return json.loads(data)

        arm = next(a for a in (json.loads(x[4:]) for x in lines if x.startswith("ARM "))
                   if a["ID"] == event.ARM)
        early = []
        ok = event.validate(one("EVENTS "), arm, early)
        polls = one("POLLS ")
        idle = one("PAIR_IDLE "), one("PAIR_END ")
        values = [cpu, 3072-arm["OK"], *metrics[1:]]
        print("COST", *values, arm["Conflicts"], one("PULL_CONFLICTS "+event.ARM+" "), "early", len(early))
        qualified = not early
        for n in "01":
            vals, timers, cold = account(ok, n, arm["Names"][event.ARM+n], width, mode >= 2, polls, idle)
            values.extend(vals)
            qualified &= not timers and (mode < 2 or cold == 32)
            print("BENEFIT", n, *vals)
        if i % 2 == 0:
            first = values, qualified
        else:
            base, pair = (first[0], values) if width == 2 else (values, first[0])
            limits = [1.05]+[1]*7+[.90, .75, .85, .85, 1, 1]*2
            ratios = [x/y if y else (float("inf") if x else 1)
                      for x, y in zip(pair, base, strict=True)]
            print("COMPARE", i//2+1, first[1] and qualified,
                  all(x <= y for x, y in zip(ratios, limits, strict=True)),
                  *(round(r, 4) for r in ratios))
    for token, rows in groups.items():
        print("STABLE", token, variance.stable(rows, 3072))


if __name__ == "__main__":
    campaign(Path(sys.argv[1]))
