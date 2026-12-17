"""Recheck the live join with a bounded, API-written, partitioned history."""
import json
import re
import subprocess
import sys
import time
from pathlib import Path

import durable_audit
import gateway_arrivals as g
import local_commit as trial
import online
import read_run
import run as r

SEED = 4096 * 9
TIMES = (1, 6, 11, 16, 20, *range(22, 200, 5), 199)


def ready(rows):
    return online.settled(rows) and all(
        len(s["roles"]) == 3 and (s["partitions"] or 0) > 1 for s in rows[-3:])


def moved(before, after, target):
    if not before or before.keys() != after.keys():
        raise ValueError("different cart keys")
    return [key for key in before if target not in before[key] and target in after[key]]


def owners(keys):
    result = r.docker("run", "--rm", "--network", r.net, "--memory", "256m",
                      "-v", f"{r.local}/check:/check:ro", "-e", "CART_KEYS="+json.dumps(keys),
                      r.image, "sh", "-ec", f"echo {r.cluster} >/tmp/fdb.cluster; "
                      "exec /check -test.v -test.timeout=20s -test.run=^TestLocalOwners$")
    data = json.loads(re.search(r"owners (.+)", result)[1])
    print("owners", json.dumps(data), flush=True)
    return data


def preload():
    epoch = time.time()
    cmd = ["docker", "run", "--rm", "--pull=never", "--network", r.net,
           "--name", r.net+"load", "--cpus", "2", "--memory", "384m",
           "-v", f"{Path('preload.js').resolve()}:/preload.js:ro",
           "grafana/k6:2.4.0", "run", "--no-usage-report", "-q", "/preload.js"]
    with subprocess.Popen(cmd) as proc:
        try:
            while True:
                try:
                    code = proc.wait(timeout=4)
                    break
                except subprocess.TimeoutExpired:
                    online.sample(epoch)
        finally:
            if proc.poll() is None:
                subprocess.run(["docker", "stop", r.net+"load"], check=False)
    print("preload exit", code, time.time()-epoch)
    if code:
        raise RuntimeError("preload failed")
    samples = []
    for _ in range(16):
        samples.append(online.sample(epoch))
        if ready(samples) and samples[-1]["receipts"] == SEED:
            return
        time.sleep(4)
    raise RuntimeError("preload did not drain and stabilize")


def run(join):
    trial.space()
    print("network", r.net, flush=True)
    try:
        r.setup(3)
        read_run.guard()
        trial.postgres()
        g.role("storage", "storage", 2, "768m", "storage", 2)
        time.sleep(3)
        trial.role("subscriber")
        for i in range(2):
            g.role("api"+str(i), "api", 2, "384m", "storage")
        time.sleep(2)
        assert r.sql("show fsync;show synchronous_commit") == "on\non"
        assert g.counters(["storage"]) == [0]
        try:
            preload()
            before = owners([])
            print("baseline", g.get("storage", "readyz"))
            code, output = online.load(join, rate=60, seconds=200, intervention=20,
                                       late=160, times=TIMES, gate=ready)
            print("end", g.get("storage", "readyz"))
            after = owners(list(before))
            print("moved", moved(before, after, r.base+"16:4500"))
        finally:
            read_run.guard()
            try:
                g.replay()
            finally:
                audit, result = durable_audit.audit()
        final = g.counters(["storage"])[0]
        print("final", final)
        lag = online.LAG.replace("sku = 'retry'", "sku = 'retry' or length(sku) = 2048")
        print("lag", r.sql(lag.replace("6000", "1200").replace("9750", "9600")))
        summary = json.loads(re.search(r"^summary (.+)$", output, re.M)[1])
        expected = SEED + 3 + sum(v["passes"] for k,v in summary.items() if ",check:" in k)
        print("expected", expected, "gateway undercount", expected-final)
        assert audit == 0 and f"durable OK events={expected}\n" in result
        return code
    finally:
        r.cleanup()
        trial.space()


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3 or sys.argv[2] not in ("control", "join"):
        raise SystemExit("python3 partitioned.py BUILD control|join")
    r.local = Path(sys.argv[1]).resolve()
    sys.exit(run(sys.argv[2] == "join"))
