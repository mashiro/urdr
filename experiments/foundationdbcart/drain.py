"""One bounded local evacuation trial. Run from experiments/foundationdbcart."""
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import durable_audit
import gateway_arrivals as g
import local_commit as trial
import online
import partitioned as p
import read_run
import run as r
import stop_probe


def cleared(output, target):
    expected = target + "  ---- Successfully excluded. It is now safe to remove this process from the cluster."
    if re.search("warning|error|not safe", output, re.I):
        return False
    return any(line.strip() == expected for line in output.splitlines())


def paired(before, after, allowed):
    return bool(before) and before.keys() == after.keys() and all(
        len(pair) == len(set(pair)) == 2 and set(pair) <= allowed for pair in after.values())


def stable(rows, connection, target, stage):
    coords = set(connection.split("@")[1].split(","))
    members = coords if stage == "tail" else coords | {target}
    stores = members if stage == "before" else coords
    if target in coords or len(coords) != 3 or not online.settled(rows):
        return False
    for s in rows[-3:]:
        roles = s["roles"]
        if (s["connection"] != connection or (s["partitions"] or 0) < 2
                or roles.keys() != members or s["storage"].keys() != stores
                or {k for k in roles if "coordinator" in roles[k]} != coords):
            return False
        if stage == "drained" and roles[target]:
            return False
        if stage == "before" and not (s["storage"][target][0] or 0):
            return False
    return True


def gaps(times, lo, hi):
    ordered = sorted(times)
    return max((b-a for a, b in zip(ordered, ordered[1:]) if lo <= b < hi), default=None)


def post(i, op, **body):
    return json.loads(r.docker("exec", r.net+"api0", "curl", "-fsS", "--max-time", "5",
                               "-H", "Content-Type: application/json", "-H",
                               "Connect-Protocol-Version: 1", "-d", json.dumps(body),
                               f"http://api{i}:8080/urdrtest.load.v1.LoadService/{op}"))


def add(i, cart, key):
    return post(i, "AddItem", cartId=cart, sku="retry", quantity=1, commandId=key)


def replay(cart, original):
    second = add(1, cart, "retry-next")
    repeated = add(1, cart, "retry-first")
    print("retry", original, second, repeated)
    assert original["token"] and original == repeated and original["token"] != second["token"]
    for i in range(2):
        assert post(i, "GetCart", cartId=cart)["lines"] == {"retry": 2}
        assert post(i, "GetTotals", cartId=cart)["items"] == 2
    print("replay OK")


def occupied(owners, coords, target):
    return paired(owners, owners, coords | {target}) and any(
        target in pair for pair in owners.values())


def initial_four(target):
    # Reuse the seed worker and its receipt check with four initial stores.
    previous = p.ready
    try:
        p.ready = lambda rows: stable(rows, r.cluster, target, "before")
        p.preload()
    finally:
        p.ready = previous
    before = p.owners([])
    assert occupied(before, set(r.cluster.split("@")[1].split(",")), target)
    return before


def placement(target):
    p.preload()
    seed = p.owners([])
    epoch = time.time()
    r.db(4, init=True)
    rows = []
    while time.time()-epoch < 180:
        time.sleep(4)
        rows.append(online.sample(epoch))
        if stable(rows, r.cluster, target, "before"):
            before = p.owners(list(seed))
            if paired(seed, before, rows[-1]["roles"].keys()) and p.moved(seed, before, target):
                return before
    raise RuntimeError("no healthy db4 seed replica")


def identities():
    return r.docker("inspect", "--format", "{{.Id}} {{.State.StartedAt}} {{.State.Running}}",
                    *(r.net+name for name in ("api0", "api1", "storage")))


def observe(epoch, before, target, probe, proc):
    rows = []
    safe = stopped = False
    coords = set(r.cluster.split("@")[1].split(","))
    elapsed = lambda: time.time()-epoch
    for t in (1, 6, 11, 16, 19, 20, *range(22, 199, 4), 199):
        time.sleep(max(0, t-elapsed()))
        assert proc.poll() is None
        if t == 19:
            cart = post(0, "CreateCart", commandId="retry-create")["cartId"]
            probe.extend([cart, add(0, cart, "retry-first")])
            print("original", elapsed(), *probe)
        if t == 20:
            assert stable(rows, r.cluster, target, "before")
            assert rows[-1]["storage"][target][1] > 0
            print("exclude", target, elapsed())
            cli = subprocess.Popen(["docker", "exec", r.net+"db1", "fdbcli", "-C",
                                    "/tmp/fdb.cluster", "--timeout", "120", "--exec",
                                    "exclude "+target], stdout=subprocess.PIPE,
                                   stderr=subprocess.STDOUT, text=True)
        rows.append(online.sample(epoch))
        assert rows[-1]["connection"] == r.cluster
        if t >= 20 and cli is not None and cli.poll() is not None:
            output = cli.communicate()[0]
            print("exclude result", elapsed(), cli.returncode, output)
            safe = cli.returncode == 0 and cleared(output, target)
            cli = None
        if safe and not stopped and elapsed() < 155 and stable(rows, r.cluster, target, "drained"):
            after = p.owners(list(before))
            assert paired(before, after, coords)
            print(stop_probe.tree(r.net+"db4"))
            ident = r.docker("inspect", "--format", "{{.Id}}", r.net+"db4")
            read_run.guard()
            if elapsed() < 155 and proc.poll() is None:
                print("stopping", elapsed())
                stop_probe.record_stop(r.net+"db4", timeout=10)
                stopped = True
                print("stopped", elapsed())
                stop_probe.events(ident)
    assert stopped and stable(rows, r.cluster, target, "tail")
    assert all(stable(rows[:i+1], r.cluster, target, "tail")
               for i, row in enumerate(rows) if row["time"] >= 160)
    assert paired(before, p.owners(list(before)), coords)


def load(before, target, probe):
    cmd = g.command(0, 60, 200)
    i = cmd.index("grafana/k6:2.4.0")
    cmd[i:i] = ["-v", f"{Path('online.js').resolve()}:/online.js:ro"]
    cmd[-1:] = ["-e", "INTERVENTION=20", "-e", "LATE=160", "/online.js"]
    # Timestamp successful checks in a private copy, leaving the workload unchanged.
    idx = next(i for i, v in enumerate(cmd) if v.endswith(":/cart.js:ro"))
    script = Path(cmd[idx].split(":")[0]).read_text()
    marker = "return passed ? body : null;"
    assert script.count(marker) == 1
    path = r.local/"timed.js"
    path.write_text(script.replace(marker, 'if (passed && op === "AddItem") console.log("ok=" + Date.now());\n  '+marker))
    cmd[idx] = f"{path}:/cart.js:ro"
    print("load", r.net)
    with tempfile.TemporaryFile(mode="w+") as log, subprocess.Popen(
            cmd, stdout=log, stderr=subprocess.STDOUT) as proc:
        try:
            # Use pread to leave the shared writer offset unchanged.
            for _ in range(100):
                start = re.search(rb"epoch=(\d+)", os.pread(log.fileno(), 8192, 0))
                if start:
                    break
                time.sleep(.1)
            assert start
            epoch = int(start[1])
            observe(epoch/1000, before, target, probe, proc)
            proc.wait(timeout=12)
        finally:
            if proc.poll() is None:
                subprocess.run(["docker", "stop", r.net+"load"], check=False)
                proc.wait(timeout=10)
            log.seek(0)
            times = []
            for line in log:
                match = re.search(r"ok=(\d+)", line)
                if match:
                    times.append(int(match[1])-epoch)
                else:
                    print(line, end="")
            print("exit", proc.returncode)
            print("success ms", json.dumps(sorted(times), separators=(",", ":")))


def run(initial):
    trial.space()
    print("network", r.net)
    try:
        r.setup(initial, init=True)
        read_run.guard()
        trial.postgres()
        g.role("storage", "storage", 2, "768m", "storage", 2)
        time.sleep(3)
        trial.role("subscriber")
        for i in range(2):
            g.role("api"+str(i), "api", 2, "384m", "storage")
        time.sleep(2)
        assert r.sql("show fsync;show synchronous_commit") == "on\non"
        first = identities()
        print("initial", first)
        probe = []
        try:
            target = r.base+"16:4500"
            before = initial_four(target) if initial == 4 else placement(target)
            load(before, target, probe)
        finally:
            read_run.guard()
            try:
                if probe:
                    replay(*probe)
            finally:
                status, result = durable_audit.audit()
                print("final", g.counters(["storage"])[0])
                print("retry SQL", r.sql("select count(*),sum(quantity) from receipts where sku='retry'"))
                last = identities()
                print("last", last)
                assert first == last and status == 0
    finally:
        stop_probe.cleanup()
        trial.space()


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3 or sys.argv[2] not in ("3", "4"):
        raise SystemExit("python3 -B drain.py BUILD 3|4")
    r.local = Path(sys.argv[1]).resolve()
    run(int(sys.argv[2]))
