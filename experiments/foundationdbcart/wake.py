"""Check four arms, including the exact grants causing helper starts."""
from collections import defaultdict
import json
from pathlib import Path
from statistics import median
import sys

from demand import lane
import event_timing as event
import history
from lane_cutoff import measure, qualifies
from lane_probe import join
import settled
import subscriber
import variance


def order():
    return [g+m for g, modes in zip("FRRF", ("0123", "3210", "0123", "3210"))
            for m in modes]


def shard(slot):
    if 1024 <= slot < 2048:
        return (17*slot+9) % 64
    if slot >= 2048 and slot % 128 < 4:
        return slot % 128
    return 47


def cost(base, arm):
    return (100*arm[0] <= 105*base[0] and arm[1] >= base[1]
            and all(y <= x for x, y in zip(base[2:], arm[2:])))


def check_probe(s, capped):
    hints = s["Other"] or []
    assert 0 <= s["Pending"] <= s["Unknown"] <= s["Checked"] < 64
    assert 0 <= s["GetNS"] <= s["InspectNS"]
    assert all(0 <= j < 64 for j in hints)
    offsets = [(j-lane(s["Position"])) % 64 for j in hints]
    assert offsets == sorted(set(offsets))
    assert all(0 < d <= s["Checked"] for d in offsets)
    assert len(hints) <= s["Checked"]-s["Unknown"]
    if capped:
        assert s["Checked"] <= 8 and len(hints) <= 2
        if len(hints) == 2:
            assert offsets[-1] == s["Checked"]


def detection(name, polls, ok, index):
    key = event.ARM+name
    calls = [(at, lane(p) if p else None, index[key, p]["Other"] or [] if p else [])
             for _, sub, p, _, at, *_ in polls if sub == key]
    waits = {k: (r["commit"], r["batch"+name][0], lane(r["pos"])) for k, r in ok.items()}
    origin = min(r["due"]-r["slot"]*7812500 for r in ok.values())
    for metric in ("lag", "pre"):
        ranked, _ = event.split_tail([(r["lag"+name] if metric == "lag" else r[name][1], k)
                                      for k, r in ok.items() if 1024 <= r["slot"] < 2048])
        counts = measure(calls, waits.values(), [waits[k] for _, k in ranked], origin)
        print("DETECT", name, metric, qualifies(counts), json.dumps(counts, sort_keys=True))


def inspect(mode, trial, polls, ok, delays):
    primary = {(sub, pos): returned for worker, sub, pos, _, returned, *_ in polls
               if not worker and pos}
    rows = [json.loads(s[7:]) for s in trial if s.startswith("SPARES ")]
    assert len(rows) == int(mode != "0")
    index = join(rows[0], [(sub, pos) for _, sub, pos, *_ in polls if pos]) if rows else {}
    for s in index.values():
        check_probe(s, mode in "23")
    lines = [s.split() for s in trial if s.startswith("WAKE "+event.ARM+" ")]
    assert len(lines) == int(mode == "3")
    launches = []
    if lines:
        _, _, n, busy, failed, data = lines[0]
        launches = [tuple(pair) for pair in json.loads(data) or []]
        assert len(set(launches)) == len(launches) == int(n) and int(failed) == 0
        assert all(k in primary and len(index[k]["Other"]) == 2 for k in launches)
        signals = sum(len(index[k]["Other"] or []) == 2 for k in primary)
        assert signals >= len(launches)+int(busy)
        print("TRIGGERS", signals, n, busy, signals-len(launches)-int(busy))
    for name in "01":
        key = event.ARM+name
        positions = {r["pos"]: r for r in ok.values()}
        if mode in "12":
            detection(name, polls, ok, index)
        for _, sub, p, _, at, *_ in polls:
            if sub == key and p and index:
                sample = index[key, p]
                start, end = positions[p]["batch"+name][:2]
                assert start <= sample["Issued"] <= sample["Selected"] <= end <= at
        causes = [p for s, p in launches if s == key]
        calls = [(p, start) for w, s, p, start, *_ in polls if w == 1 and s == key]
        assert 0 <= len(causes)-len(calls) <= 1
        for p, (_, start) in zip(causes, calls):
            delta = start-primary[key, p]
            assert delta >= 0
            delays.append(delta)
        hits = sum(bool(p) for p, _ in calls)
        cold = [r for r in ok.values() if r["slot"] >= 2048 and r["slot"] % 128 < 4]
        cold_positions = {r["pos"] for r in cold}
        helped = {positions[p]["batch"+name] for p, _ in calls if p}
        print("HELPED", name, len(helped),
              sum(r["batch"+name] in helped for r in ok.values()),
              sum(r["batch"+name] in helped for r in cold))
        probes = [s for (sub, _), s in index.items() if sub == key]
        print("HELPER", name, len(causes), hits, len(calls)-hits, len(causes)-len(calls),
              "coldCauses", sum(p in cold_positions for p in causes),
              "coldDelivered", sum(p in cold_positions for p, _ in calls),
              "cold", len(cold), *event.tails(r["lag"+name] for r in cold),
              max(r["lag"+name] for r in cold))
        print("PROBES", name, len(probes), *(sum(s[k] for s in probes)
              for k in ("Checked", "Unknown", "Pending", "InspectNS")),
              sum(len(s["Other"] or []) >= 2 for s in probes))
        if len(cold) != 32:
            print("REJECT cold", name)
        if mode == "3" and (not causes or 10*hits < 9*len(causes)):
            print("REJECT hit rate", name)


def campaign(path):
    lines = path.read_text().splitlines()
    assert lines[1] == "100" and lines[-1] == "COMPLETE"
    print("GUARDS", *variance.pressure(path.with_suffix(".monitor").read_text().splitlines()))
    settled.coverage(path, lines)
    edges = [i for i, s in enumerate(lines) if s.startswith("GROUP ")]
    assert ["".join(lines[i].split()[1:]) for i in edges] == order()
    seed = history.process(lines[:edges[0]], "seed", 0)
    cells = defaultdict(list)
    block = {}
    delays = []
    for i, (cell, start, end) in enumerate(zip(order(), edges, edges[1:]+[len(lines)]), 1):
        group, mode = cell
        trial = lines[start:end]
        assert [s for s in trial if s.startswith(("REPLICAS ", "WAKE_MODE "))] == [
            "WAKE_MODE "+mode, "REPLICAS 1"]
        print("TRIAL", i, cell)
        for check in (settled.verify_status, settled.timing):
            try:
                check(trial, settled.WARM)
            except ValueError as error:
                print("REJECT", check.__name__, i, error)
        event.idle(i, trial)
        metrics, cpu = history.process(trial, group, seed)
        cells[cell].append(metrics)
        arm = [json.loads(s[4:]) for s in trial if s.startswith("ARM ")][-1]
        events, = [json.loads(s[7:]) for s in trial if s.startswith("EVENTS ")]
        polls, = [json.loads(s[6:]) for s in trial if s.startswith("POLLS ")]
        rejected = []
        ok = event.validate(events, arm, rejected)
        if rejected:
            print("REJECT clock", i, len(rejected), "slot/ns", sorted(rejected))
        inspect(mode, trial, polls, ok, delays)
        conflicts, = [int(s.split()[2]) for s in trial if s.startswith("PULL_CONFLICTS "+event.ARM+" ")]
        print("COST", cell, cpu, arm["SkippedLate"], arm["SkippedBusy"], arm["Conflicts"],
              conflicts, *arm["ScheduledUS"])
        u = []
        for name in "01":
            stats = arm["Names"][event.ARM+name]
            assert stats["Gets"] == 128*stats["Scans"]
            print("DELIVERY", name, stats["Pulls"], stats["Empty"], stats["Gets"],
                  stats["Checked"], *stats["PullUS"], *stats["AckUS"], *stats["LagUS"])
            width = 1 + int(any(w and sub == event.ARM+name for w, sub, *_ in polls))
            timers = []
            subscriber.timelines(ok, polls, name, width, stats, shard, timers)
            if timers:
                print("REJECT timer", i, name, len(timers), "worker/return/deltaNS", timers)
            u.extend(subscriber.cohort(ok, name, width == 1)[:2])
        block[mode] = ([cpu, *metrics], u)
        if i % 4 == 0:
            for ref, other in ("01", "02", "03", "23"):
                base, new = block[ref][0], block[other][0]
                print("COMPARE", i//4, ref, other, cost(base, new),
                      *(round(y/x, 5) for x, y in zip(base, new)))
            ratios = [y/x if x else None for x, y in zip(block["2"][1], block["3"][1])]
            print("BENEFIT", i//4, all(v is not None and v <= .85 for v in ratios), *ratios)
            block.clear()
    for cell, rows in sorted(cells.items()):
        print("STABLE", cell, variance.stable(rows, 3072),
              [(min(x), max(x)) for x in zip(*rows)])
    if delays:
        print("DISPATCH_NS", len(delays), median(delays), *event.tails(delays), max(delays))
    print("DIAGNOSTIC ONLY")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    campaign(Path(sys.argv[1]))
