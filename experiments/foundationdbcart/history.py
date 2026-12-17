import json
import sys
from collections import defaultdict
from pathlib import Path

from variance import count, counters, pressure, report, stable, verify_audits


def check_order(order):
    if order != "FRRFRFFR":
        raise ValueError(order)


def seed_count(counts):
    n = sum(counts)
    if not 38000 <= n <= 42000:
        raise ValueError(n)
    return n


def cpu(left, right):
    wall, test, fdb, sql = [b-a for a, b in zip(left[:4], right[:4])]
    assert wall > 0 and min(test, fdb, sql) >= 0
    return wall, test*10000, fdb*10000, sql


def process(lines, group, seed):
    states, replay, samples, arms = {}, {}, {}, {}
    bins = defaultdict(dict)
    audit = []
    assert lines.count("PASS") == 1
    for line in lines:
        if line.startswith("STATE "):
            _, name, stage, *values = line.split()
            assert (name, stage) not in states
            states[name, stage] = list(map(int, values))
        elif line.startswith("REPLAY "):
            _, name, n = line.split()
            assert name not in replay
            replay[name] = int(n)
        elif line.startswith("AUDIT "):
            _, name, *data = line.split()
            audit.append((name, *map(int, data)))
        elif line.startswith("ARM "):
            a = json.loads(line[4:])
            name = a["ID"]
            assert name not in arms
            assert a["OK"] == replay[name] and a["Errors"] == a["Other"] == 0
            assert a["Attempts"] == a["OK"] + a["Conflicts"]
            assert a["Slots"] == a["OK"] + a["SkippedLate"] + a["SkippedBusy"]
            assert len(a["Names"]) == 2
            for s in a["Names"].values():
                assert s["Acked"] == s["Delivered"] == a["OK"]
                assert s["Full"] == s["Scans"] and not s["Failures"]
            arms[name] = a
        elif line.startswith("SAMPLES "):
            _, name, data = line.split(maxsplit=2)
            assert name not in samples
            samples[name] = json.loads(data)
            assert all(s["Files"]["/sys/fs/cgroup/cpu.max"].split() == ["200000", "100000"]
                       for s in samples[name])
        elif line.startswith("BIN "):
            _, name, sec, data = line.split(maxsplit=3)
            assert int(sec) not in bins[name]
            bins[name][int(sec)] = json.loads(data)
    assert replay.keys() == arms.keys() == samples.keys() == bins.keys()
    verify_audits(replay, audit)
    for name, a in arms.items():
        seconds = a["Slots"] // a["Rate"]
        assert len(samples[name]) >= seconds + 1
        assert samples[name][-1]["US"] >= seconds * 1000000
        assert max(bins[name]) < len(samples[name])-1
        assert set(range(seconds)) <= bins[name].keys()
        expected = dict(late=a["SkippedLate"], busy=a["SkippedBusy"],
                        conflict=a["Conflicts"])
        for k in ("start", "write", "commit", "ack0", "ack1"):
            expected[k] = a["OK"]
        for k, v in expected.items():
            assert sum(count(b, k) for b in bins[name].values()) == v, (name, k)

        print("WORK", group, name, a["OK"], a["SkippedLate"], a["SkippedBusy"],
              *cpu(states[name, "before"], states[name, "after"]),
              "closed", *states[name, "closed"][4:])
    if group == "seed":
        assert list(arms) == [f"a400{i:02}UF2" for i in range(4)]
        assert all(a["Slots"] == 10000 and a["Rate"] == 400 for a in arms.values())
        return seed_count(replay.values())
    warm, name = "a12800YF2", "a12801YF2"
    assert list(arms) == [warm, name]
    assert arms[warm]["Slots"] == 768 and all(a["Rate"] == 128 for a in arms.values())
    ready = states["process", "ready"]
    assert ready[-2:] == [0, 0]
    print("IDLE", group, *cpu(states["process", "idle"], ready), "ready", *ready[4:])
    a = arms[name]
    prior = replay[warm] + (seed if group == "R" else 0)
    metrics = report(a, bins[name], samples[name], prior)
    delta = [y-x for x, y in zip(counters(samples[name][0]), counters(samples[name][-1]))]
    print("SUMMARY", group, *metrics, "start", *a["StartUS"], "drainMS", a["DrainMS"],
          "behind", *(a["Names"][name+k]["Behind"] for k in "01"), "resources", *delta)
    return metrics, delta[0]


def campaign(path):
    print("GUARDS", *pressure(path.with_suffix(".monitor").read_text().splitlines()))
    lines = path.read_text().splitlines()
    assert lines[1] == "100" and lines[-1] == "COMPLETE"
    edges = [i for i, line in enumerate(lines) if line.startswith("GROUP ")]
    order = "".join(lines[i].split()[1] for i in edges)
    check_order(order)
    seed = process(lines[:edges[0]], "seed", 0)
    print("SEED", seed)
    groups = defaultdict(list)
    pair = {}
    for i, (g, start, end) in enumerate(zip(order, edges, edges[1:]+[len(lines)])):
        print("TRIAL", i+1, g)
        row, usage = process(lines[start:end], g, seed)
        groups[g].append(row)
        pair[g] = usage, row[2]
        if i % 2:
            print("R/F cpu p99", *(round(x/y, 4) for x, y in zip(pair["R"], pair["F"])))
    for g, rows in groups.items():
        print("STABLE", g, stable(rows, 3072), "ranges",
              [(min(x), max(x)) for x in zip(*rows)])


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    campaign(Path(sys.argv[1]))
