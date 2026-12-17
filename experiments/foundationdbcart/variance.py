import json
import sys
from pathlib import Path
from collections import defaultdict


def stable(rows, slots):
    ok, *tails = zip(*rows)
    return (len(rows) == 4 and 100 * (max(ok) - min(ok)) <= slots
            and all(0 < min(t) and 5 * max(t) <= 6 * min(t) for t in tails))


def count(row, key):
    return row.get(key, (0,))[0]


def intervals(bins):
    pending = [0, 0]
    for sec in range(max(bins)+1):
        row = bins.get(sec, {})
        for n in range(2):
            pending[n] += count(row, "commit") - count(row, f"ack{n}")
        yield tuple(pending)
    assert pending == [0, 0]


def counters(sample):
    files = sample["Files"]
    cpu = dict(line.split() for line in files["/sys/fs/cgroup/cpu.stat"].splitlines())
    values = [int(cpu[k]) for k in ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec")]
    for key in ("cpu", "io", "memory"):
        lines = files["/proc/pressure/"+key].splitlines()
        values.append(int(lines[0].split("total=")[1]))
    return values


def pressure(lines):
    readings = []
    for i, line in enumerate(lines):
        if line.endswith("Z"):
            host, free, avail, psi, disk = lines[i+1:i+6]
            readings.append((int(host.split()[1]), int(free.rstrip("%")),
                             int(avail), float(psi.split("=")[1]), int(disk)))
    host, free, avail, psi, disk = zip(*readings)
    assert min(host) >= 13631488 and min(disk) >= 13631488
    assert min(free) >= 15 and min(avail) >= 1048576 and max(psi) < 5
    return len(readings), min(host), min(free), min(avail), max(psi), min(disk)


def report(a, bins, samples, prior):
    name, rate, ok = a["ID"], a["Rate"], a["OK"]
    names = [a["Names"][name+str(n)] for n in range(2)]
    assert a["Slots"] == rate*24 == ok+a["SkippedLate"]+a["SkippedBusy"]+a["Errors"]
    assert a["Errors"] == a["Other"] == 0
    assert a["Attempts"] == ok+a["Conflicts"]
    assert all(n["Acked"] == n["Delivered"] == ok and n["Full"] == n["Scans"]
               and not n["Failures"] for n in names)
    expected = dict(late=a["SkippedLate"], busy=a["SkippedBusy"], start=ok,
                    conflict=a["Conflicts"], commit=ok, write=ok, ack0=ok, ack1=ok)
    for k, v in expected.items():
        assert sum(count(row, k) for row in bins.values()) == v, (name, k, v)
    assert len(samples) >= 25 and samples[-1]["US"] >= 24000000
    quota, period = map(int, samples[0]["Files"]["/sys/fs/cgroup/cpu.max"].split())
    assert quota == 2*period and period in (100000, 20000)
    skew = max(abs(s["US"]-i*1000000) for i, s in enumerate(samples[:-1]))
    assert skew < 100000, skew
    print("WINDOW", name, "priorOK", prior, "periodUS", period, "maxSkewUS", skew)
    print("sec endUS inflight cpuUS periods throttles throttleUS cpuSomeUS ioSomeUS memSomeUS",
          "late busy conflict commit pending0 pending1",
          "start_n_p95_p99 write_n_p95_p99 ack0_n_p95_p99 ack1_n_p95_p99")
    total = overlap = clean = prev = 0
    queues = list(intervals(bins))
    for i, (left, right) in enumerate(zip(samples, samples[1:])):
        delta = [y-x for x, y in zip(counters(left), counters(right))]
        row = bins.get(i, {})
        busy = count(row, "busy")
        total += delta[2]
        if delta[2]:
            overlap += busy
        elif not prev:
            clean += busy
        prev = delta[2]
        print(i, right["US"], right["Inflight"], *delta,
              *(count(row, k) for k in ("late", "busy", "conflict", "commit")),
              *queues[min(i, len(queues)-1)],
              *(",".join(map(str, row.get(k, (0, 0, 0)))) for k in ("start", "write", "ack0", "ack1")))
    assert max(bins) < len(samples)-1
    for label, seconds in (("H", [*range(8), *range(16, 24)]), ("U", range(8, 16))):
        def amount(key):
            return sum(count(bins[i], key) for i in seconds)

        print("CLOCK", name, label, "conflicts commits", amount("conflict"), amount("commit"),
              "maxPending", *(max(queues[i][n] for i in seconds) for n in range(2)),
              "inflight", min(samples[i+1]["Inflight"] for i in seconds),
              max(samples[i+1]["Inflight"] for i in seconds))
    metrics = [ok, *a["ScheduledUS"], *names[0]["LagUS"], *names[1]["LagUS"]]
    print("RESULT", name, *metrics, "late busy", a["SkippedLate"], a["SkippedBusy"],
          "conflicts", a["Conflicts"], "throttles overlap clean", total, overlap, clean)
    assert len(a["Phases"]) == 3
    for i, phase in enumerate(a["Phases"]):
        assert phase["Late"] + phase["Busy"] + phase["OK"] == rate * 8
        assert all(n["Phases"][i]["Acked"] == phase["OK"] for n in names)
        print("PHASE", name, i, phase["OK"], phase["Late"], phase["Busy"],
              *phase["WriteUS"], *names[0]["Phases"][i]["LagUS"],
              *names[1]["Phases"][i]["LagUS"])
    return metrics


def verify_audits(replay, audit):
    expected = [(name+suffix, ok, 2*ok, 64)
                for name, ok in replay.items() for suffix in "01"]
    assert sorted(audit) == sorted(expected)


def campaign(lines):
    bins = defaultdict(dict)
    samples, replay, audit = {}, {}, []
    rows = defaultdict(list)
    rates = [512, 128, 128, 512] * 2
    prior = index = 0
    periods = set()
    totals = defaultdict(int)
    for line in lines:
        if line.startswith("BIN "):
            _, name, sec, data = line.split(maxsplit=3)
            assert int(sec) not in bins[name]
            bins[name][int(sec)] = json.loads(data)
        elif line.startswith("SAMPLES "):
            _, name, data = line.split(maxsplit=2)
            assert name not in samples
            samples[name] = json.loads(data)
            periods.update(s["Files"]["/sys/fs/cgroup/cpu.max"] for s in samples[name])
        elif line.startswith("REPLAY "):
            _, name, n = line.split()
            assert name not in replay
            replay[name] = int(n)
        elif line.startswith("AUDIT "):
            _, name, n, units, lanes = line.split()
            audit.append((name, int(n), int(units), int(lanes)))
        elif line.startswith("ARM "):
            a = json.loads(line[4:])
            rate, name = a["Rate"], a["ID"]
            assert name == f"a{rates[index]}{index:02}YF2" and rate == rates[index]
            assert replay[name] == a["OK"]
            rows[rate].append(report(a, bins[name], samples[name], prior))
            for k in ("Slots", "SkippedLate", "SkippedBusy", "Errors", "OK",
                      "InWindow", "Attempts", "Conflicts"):
                totals[k] += a[k]
            prior += a["OK"]
            index += 1
    assert len(periods) == 1
    assert index == 8 and len(audit) == 16 and lines[-1].strip() == "PASS"
    verify_audits(replay, audit)
    print("TOTAL", dict(totals))
    for rate, data in rows.items():
        print("STABLE", rate, stable(data, rate*24), "ranges",
              [(min(x), max(x)) for x in zip(*data)])


if __name__ == "__main__":
    path = Path(sys.argv[1])
    print("MONITOR", *pressure(path.with_suffix(".monitor").read_text().splitlines()))
    with path.open() as f:
        campaign(f.readlines())
