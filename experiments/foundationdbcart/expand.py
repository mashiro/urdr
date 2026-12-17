"""Add a fourth zone to a populated double cluster."""

import json
import time

import run as r


def status():
    print(time.time(), r.cli("status details"), flush=True)
    raw = r.cli("status json")
    cluster = json.loads(raw[raw.index("{") :])["cluster"]
    storage = {}
    for process in cluster["processes"].values():
        for role in process.get("roles", []):
            if role["role"] == "storage":
                storage[process["address"]] = role
    print("storage roles", json.dumps(storage), flush=True)
    return storage


try:
    r.setup(3)
    r.services()
    r.load("32", "10s")
    r.load("128", "30s")
    before = status()
    r.db(4)
    time.sleep(6)
    status()
    r.load("128", "30s")
    after = status()
    # Exercise evacuation of an original storage process. Keep its coordinator alive.
    candidates = set(before) & set(after)
    target = max(
        sorted(candidates), key=lambda addr: after[addr].get("stored_bytes", 0)
    )
    print("evacuate", target, flush=True)
    print(r.cli("exclude no_wait " + target))
    for _ in range(12):
        time.sleep(5)
        progress = r.cli("exclude no_wait " + target)
        print(time.time(), progress, flush=True)
        if "success" in progress.lower():
            break
    status()
    for _ in range(36):
        time.sleep(5)
        health = r.cli("status")
        print(
            time.time(),
            [
                line
                for line in health.splitlines()
                if "Replication health" in line or "Moving data" in line
            ],
            flush=True,
        )
        if "Healthy" in health and "1 machines" in health:
            break
    final = status()
    assert target not in final and "Healthy" in health
    r.audit()
    r.load("32", "5s")
finally:
    r.cleanup()
