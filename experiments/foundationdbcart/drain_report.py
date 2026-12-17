"""Review a retained live drain log offline."""
import json
import re
import sys
from pathlib import Path

from drain import cleared, gaps, occupied, paired, stable
from partitioned import SEED
from partitioned_report import samples


def phase(metrics, name, seconds):
    def metric(key, tag=""):
        return metrics[key+"{phase:"+name+tag+"}"]

    n = metric("cycle_starts")["count"]
    completed = metric("cycle_completions")["count"]
    adds = metric("checks", ",check:AddItem")["passes"]
    creates = metric("checks", ",check:CreateCart")["passes"]
    lag = metric("start_lag_ms")["p(99)"]
    http = metric("http_req_duration", ",op:AddItem")
    clean = (n == completed == adds == seconds*60 and lag <= 20
             and metric("checks")["fails"] == metric("http_req_failed")["passes"] == 0
             and metric("checks")["passes"] == 3*n+creates)
    return dict(starts=n, missed=seconds*60-n, completed=completed, adds=adds,
                creates=creates, rate=adds/seconds, p95=http["p(95)"], p99=http["p(99)"],
                lag99=lag, clean=clean)


def report(path):
    log = path.read_text()
    setup, live = log.split("\nload uf")
    rows = samples(live)
    connection = rows[0]["connection"]
    coords = set(connection.split("@")[1].split(","))
    target, = rows[0]["roles"].keys()-coords
    assert stable(samples(setup), connection, target, "before")
    assert stable(samples(live.split("\nexclude ")[0]), connection, target, "before")
    assert all(s["connection"] == connection for s in samples(log))
    before = [json.loads(line[7:]) for line in setup.splitlines()
              if line.startswith("owners ")][-1]
    drained, tail = [json.loads(line[7:]) for line in live.splitlines()
                     if line.startswith("owners ")]
    keys = [key for key in before if target in before[key]]
    assert occupied(before, coords, target)
    assert paired(before, drained, coords) and paired(before, tail, coords)
    print("db4 keys", len(keys), "of", len(before), [k[:6] for k in keys])
    pre_stop, post_stop = live.split("\nstopping ")
    assert stable(samples(pre_stop), connection, target, "drained")
    result = re.split(r"^exclude result [\d.]+ 0 ", pre_stop, flags=re.M)
    assert len(result) == 2 and cleared(result[1].split("\nsample ")[0], target)
    assert float(post_stop.split()[0]) < 155
    assert stable(samples(post_stop), connection, target, "tail")
    assert rows[-1]["time"] >= 199
    assert all(stable(rows[:i+1], connection, target, "tail")
               for i, s in enumerate(rows) if s["time"] >= 160)
    print("minimum MiB", min(s["available"] for s in samples(log)),
          min(s["free"] for s in samples(log)))
    print("non-full", [s["time"] for s in rows if not s["full"]])
    metrics = json.loads(re.search(r"^summary (.+)$", live, re.M)[1])
    times = json.loads(re.search(r"^success ms (.+)$", live, re.M)[1])
    expected, adds = SEED+3, 0
    clean = True
    for name, a, b in (("pre", 0, 20), ("middle", 20, 160), ("late", 160, 200)):
        stats = phase(metrics, name, b-a)
        expected += stats["creates"]+stats["adds"]
        adds += stats["adds"]
        clean &= stats["clean"]
        end = b*1000 if b < 200 else max(times)+1
        print(name, stats, "successes by wall time", sum(a*1000 <= t < end for t in times),
              "max gap ms", gaps(times, a*1000, end))
    assert len(times) == adds and times == sorted(times)
    exclude = float(re.search(r"^exclude [^ ]+ ([\d.]+)", live, re.M)[1])
    stopping = float(post_stop.split()[0])
    stopped = float(re.search(r"^stopped ([\d.]+)", live, re.M)[1])
    for name, a, b in (("evacuating", exclude, stopping), ("stopping", stopping, stopped),
                       ("after stop", stopped, 200)):
        count = sum(a*1000 <= t < b*1000 for t in times)
        print(name, count, count/(b-a), gaps(times, a*1000, b*1000))
    drops = metrics["dropped_iterations"]["count"]
    print("drops", drops, "clean", clean and not drops and "\nexit 0\n" in live)
    print("largest gap", max((b-a, a, b) for a, b in zip(times, times[1:])))
    assert "replay OK\n" in live and "retry SQL 2|2\n" in live
    assert f"durable OK events={expected}\n" in live and "rejections=0\n" in live
    print("durable", expected, "gateway delta", int(re.search(r"^final (\d+)", live, re.M)[1])-expected)
    assert setup.split("\ninitial ")[1].splitlines()[:3] == live.split("\nlast ")[1].splitlines()[:3]
    assert "Traceback" not in log


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    report(Path(sys.argv[1]))
