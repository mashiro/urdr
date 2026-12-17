"""Single-cluster gateway parallelism control. Run beside gateway_arrivals.py."""

import json
import sys
import time
from pathlib import Path

import durable_audit
import gateway_arrivals as g
import local_commit as trial
import read_run
import run as r

FIRST = ("S2", "S1", "D1", "D2")
ORDER = FIRST + FIRST[::-1]


def audit_total(previous, counters, load_events, output):
    current = previous + load_events + 3
    g.verify([previous, *counters], current, output)
    return current


def placement():
    status = json.loads(r.cli("status json"))["cluster"]
    processes = status["processes"]
    roles = {p["address"]: sorted(x["role"] for x in p["roles"]) for p in processes.values()}
    assert len(roles) == 3 and status["configuration"]["redundancy_mode"] == "double"
    print("placement", json.dumps(roles, sort_keys=True), flush=True)


def arm(index, condition, previous):
    print("condition", index, condition, flush=True)
    trial.space()
    read_run.guard()
    gateways = ["storage"] if condition[0] == "S" else ["storage", "gw1"]
    slots = int(condition[1])
    quota = 2//len(gateways)
    persistent = len(r.names)
    for name in gateways:
        g.role(name, "storage", quota, f"{768//len(gateways)}m", name, slots)
    time.sleep(3)
    trial.role("subscriber")
    for i in range(2):
        g.role(f"api{i}", "api", 2, "384m", gateways[i%len(gateways)])
    time.sleep(2)
    for name in gateways:
        config = r.docker("exec", r.net+name, "sh", "-ec",
                          "echo $GOMAXPROCS; cat /sys/fs/cgroup/cpu.max")
        observed, budget, period = map(int, config.split())
        assert observed == slots and budget == period*quota
        print("config", name, observed, budget, period)
    assert r.sql("show fsync;show synchronous_commit") == "on\non"
    assert g.counters(gateways) == [0]*len(gateways)
    placement()
    total = g.stage(index*2, gateways, 200, 6)
    total += g.stage(index*2+1, gateways, 200, 20)
    placement()
    g.replay(f"arm{index}-")
    status, output = durable_audit.audit()
    assert status == 0
    counters = g.counters(gateways)
    current = audit_total(previous, counters, total, output)
    print("final", json.dumps(counters), flush=True)
    r.docker("rm", "-f", *r.names[persistent:])
    del r.names[persistent:]
    return current


def run(path, order):
    r.local = path.resolve()
    if not (r.local/"probe.go").is_file():
        raise ValueError("Use local-build.sh --gateway")
    trial.space()
    print("network", r.net, flush=True)
    try:
        r.setup(3)
        read_run.guard()
        trial.postgres()
        previous = 0
        for index, condition in enumerate(order):
            previous = arm(index, condition, previous)
    finally:
        r.cleanup()
        trial.space()


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    orders = {"full": ORDER, "forward": FIRST, "reverse": FIRST[::-1]}
    run(Path(sys.argv[1]), orders[sys.argv[2]])
