"""Report the two retained arms without contacting the cluster."""
import json
import re
import sys
from pathlib import Path

from online import settled
from online_report import evidence, pressure
from partitioned import moved, ready, SEED, TIMES


def placement(rows, target, keys):
    if not keys or not evidence(rows, target):
        return False, None
    # Only count a settled tail that survives through the last observation.
    start = None
    for i in range(len(rows)-1, 1, -1):
        tail = rows[i-2:i+1]
        if not settled(tail) or not all(target in r["storage"] and
                                        r["storage"][target][0] for r in tail):
            break
        start = rows[i]["time"]
    return True, start


def samples(text):
    return [json.loads(line[7:]) for line in text.splitlines() if line.startswith("sample ")]


def report(path):
    log = path.read_text()
    seed, load = log.split("\nload uf")
    pre = samples(seed.split("preload exit 0 ")[1])
    rows = samples(load)
    assert ready(pre) and pre[-1]["receipts"] == SEED
    assert len(rows) == len(TIMES) and ready(rows[:4])
    assert len({s["connection"] for s in pre+rows}) == 1
    before, after = [json.loads(l[7:]) for l in log.splitlines() if l.startswith("owners ")]
    print(path.stem, "seed", pre[-1]["time"], pre[-1]["partitions"], pre[-1]["logical"])
    print("min MiB", min(s["available"] for s in samples(log)), min(s["free"] for s in samples(log)))
    print("pre", rows[3]["storage"], "end", rows[-1]["storage"])
    print("non-full", [s["time"] for s in rows if not s["full"]])
    if path.stem == "join":
        target, = rows[-1]["roles"].keys() - rows[3]["roles"].keys()
        keys = moved(before, after, target)
        print("keys", len(keys), "of", len(before), [k[:6] for k in keys])
        print("movement, stable at", placement(rows[3:], target, keys))
    else:
        assert all(len(s["roles"]) == 3 for s in rows)
        print("changed", sum(sorted(before[k]) != sorted(after[k]) for k in before))
    for i, row in enumerate(rows):
        if not i or any(rows[i-1][k] != row[k] for k in ("roles", "health", "moving", "partitions")):
            print(row["time"], row["health"], row["partitions"], row["moving"], row["roles"])
    summary = json.loads(re.search(r"^summary (.*)$", load, re.M)[1])
    lag = re.findall(r"^(?:lag )?[123]\|(\d+)\|\{([\d.]+),([\d.]+)\}$", load, re.M)
    assert len(lag) == 3
    print("receipt count and lag p95/p99", lag)
    expected = SEED+3
    starts = 0
    for phase, seconds, a, b in (("pre", 20, 0, 4), ("middle", 140, 4, TIMES.index(162)),
                                ("late", 40, TIMES.index(162), -1)):
        def metric(key, tag=""):
            return summary[key+"{phase:"+phase+tag+"}"]

        n = metric("cycle_starts")["count"]
        starts += n
        assert n == metric("cycle_completions")["count"] == metric("checks", ",check:AddItem")["passes"]
        c = metric("checks", ",check:CreateCart")["passes"]
        expected += n+c
        assert metric("checks")["passes"] == 3*n+c
        assert metric("checks")["fails"] == metric("http_req_failed")["passes"] == 0
        http = metric("http_req_duration", ",op:AddItem")
        print(phase, n, c, n/seconds, http["p(95)"], http["p(99)"], metric("start_lag_ms")["p(99)"],
              pressure(rows[a]["psi"], rows[b]["psi"]), rows[b]["gateway"])
    drops = summary["dropped_iterations"]["count"]
    assert starts == summary["start_lag_ms"]["count"] and 0 <= 12000-starts <= drops
    valid = drops == 0 and summary["start_lag_ms"]["p(99)"] <= 20
    assert (" exit 0\n" if valid else " exit 99\n") in load
    print("missed", 12000-starts, "drops", drops, "arrival gate", valid)
    assert sum(int(row[0]) for row in lag) == expected-SEED-3
    gateway = int(re.search(r"^final (\d+)$", load, re.M)[1])
    assert 0 <= gateway <= expected
    assert f"expected {expected} gateway undercount {expected-gateway}\n" in load
    assert "replay OK" in load and f"durable OK events={expected}\n" in load
    print("audit", expected)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    for name in ("join", "control"):
        report(Path(sys.argv[1]) / (name+".log"))
