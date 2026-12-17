"""Single-use local recovery experiment. See LIVE_RECOVERY.md."""
import concurrent.futures
import json
import re
import shutil
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import drain
import durable_audit
import gateway_arrivals as g
import local_commit as trial
import online
import partitioned as p
import read_run
import run as r

LIMITS = ("max_zone_failures_without_losing_availability",
          "max_zone_failures_without_losing_data")


def tolerant(samples):
    return len(samples) >= 3 and all((s or {}).get(k, 0) >= 1
                                     for s in samples[-3:] for k in LIMITS)


def owned(expected, actual, labels, tag):
    return expected == actual and (labels or {}).get("trial") == tag


def window(rows, lo, hi):
    times = sorted(b for _, b, status in rows if status == "ok")
    return (sum(lo <= a < hi for a, _, _ in rows),
            sum(lo <= b < hi for _, b, _ in rows),
            sum(lo <= b < hi for b in times), drain.gaps(times, lo, hi))


def cart_for(keys, target):
    for key, pair in keys.items():
        if target in pair and key.startswith(("02650002", "02680002", "026f0002")):
            cart = bytes.fromhex(key)[4:36].decode()
            assert re.fullmatch("[0-9a-f]{32}", cart)
            return cart


# All mutable Docker operations use returned IDs or labelled fresh volumes.
docker = trial.docker
ids = {}
acknowledged = []
volumes = []
network = None


def inspect(name):
    ident = ids[name]
    info = json.loads(docker("inspect", ident))[0]
    assert owned(ident, info["Id"], info["Config"]["Labels"], r.net)
    assert info["Name"] == "/" + r.net + name
    assert info["HostConfig"]["NetworkMode"] in (network, r.net)
    return info


def start(name, cpu, mem, *args, volume=None):
    flags = []
    if volume:
        vol = r.net + name
        assert not docker("volume", "ls", "-q", "--filter", "name="+vol)
        assert docker("volume", "create", "--label", "trial="+r.net, vol) == vol
        volumes.append(vol)
        flags = ["-v", vol+":"+volume]
    ids[name] = docker("create", "--pull=never", "--label", "trial="+r.net,
                       "--name", r.net+name, "--network", r.net, "--network-alias", name,
                       "--cpus", str(cpu), "--memory", mem, *flags, *args)
    docker("start", inspect(name)["Id"])
    print("created", name, ids[name])


def setup():
    global network
    r.net = "live" + uuid.uuid4().hex
    r.start = start
    network = docker("network", "create", "--internal", "--label", "trial="+r.net, r.net)
    info = json.loads(docker("network", "inspect", network))[0]
    assert info["Internal"] and owned(network, info["Id"], info["Labels"], r.net)
    print("internal", r.net, network)
    r.base = info["IPAM"]["Config"][0]["Subnet"].split("/")[0].rsplit(".", 1)[0]+"."
    r.cluster = "cart:trial@" + ",".join(r.base+str(i)+":4500" for i in range(3, 6))
    for i in range(1, 5):
        r.db(i, init=True)
    time.sleep(2)
    print(r.cli("configure new double ssd"))
    guard()
    trial.postgres()
    g.role("storage", "storage", 2, "768m", "storage", 2)
    time.sleep(3)
    trial.role("subscriber")
    for i in range(2):
        g.role("api"+str(i), "api", 2, "384m", "storage")
    time.sleep(2)
    assert r.sql("show fsync;show synchronous_commit") == "on\non"


def cleanup():
    for name in reversed(ids):
        print("removed", docker("rm", "-fv", inspect(name)["Id"]))
    for vol in volumes:
        obj = json.loads(docker("volume", "inspect", vol))[0]
        assert owned(vol, obj["Name"], obj["Labels"], r.net)
        print("removed", docker("volume", "rm", vol))
    if network:
        obj = json.loads(docker("network", "inspect", network))[0]
        assert owned(network, obj["Id"], obj["Labels"], r.net)
        print("removed", docker("network", "rm", network))


def guard():
    assert shutil.disk_usage(".").free >> 30 >= 14
    read_run.guard()


def ready(rows):
    return (drain.stable(rows, r.cluster, target, "before")
            and tolerant([s["tolerance"] for s in rows]))


def seed():
    start("seed", 2, "384m", "-v", f"{Path('preload.js').resolve()}:/preload.js:ro",
          "grafana/k6:2.4.0", "run", "--no-usage-report", "-q", "/preload.js")
    while inspect("seed")["State"]["Running"]:
        guard()
        time.sleep(3)
    print(docker("logs", ids["seed"]))
    assert inspect("seed")["State"]["ExitCode"] == 0
    rows = []
    for _ in range(24):
        guard()
        rows.append(online.sample(epoch))
        if ready(rows) and rows[-1]["receipts"] == p.SEED:
            owners = p.owners([])
            if drain.occupied(owners, coords, target) and cart_for(owners, target):
                return cart_for(owners, target), owners
        time.sleep(3)
    raise RuntimeError("placement unavailable")


def db4(running):
    obj = inspect("db4")
    state = obj["State"]
    assert state["Running"] == running and not state["OOMKilled"]
    assert [v["Name"] for v in obj["Mounts"] if v["Destination"] == "/data"] == [r.net+"db4"]
    if running:
        net = obj["NetworkSettings"]["Networks"][r.net]
        assert net["NetworkID"] == network and net["IPAddress"]+":4500" == target
    print("db4", obj["Id"], r.net+"db4", state["StartedAt"], state["ExitCode"], running)
    return obj["Id"]


def now():
    return round(time.monotonic()-origin, 6)


def write(key):
    a = now()
    print("start", a, key)
    try:
        result = drain.post(0, "AddItem", cartId=cart, commandId=key, sku=key, quantity=1)
        status = "ok" if result.get("token") and result.get("version") else "unknown"
    except subprocess.CalledProcessError as e:
        status = "timeout" if e.returncode == 28 else "unknown"
        result = e.returncode
    b = now()
    print("end", b, key, status, json.dumps(result))
    if status == "ok":
        acknowledged.append(key)
    return a, b, status, key, result


def drive():
    pending = []
    with concurrent.futures.ThreadPoolExecutor(12) as pool:
        for i in range(100):
            time.sleep(max(0, i/2-now()))
            if now() > i/2+.25:
                print("miss", i)
                continue
            pending.append(pool.submit(write, f"live-{i}"))
    return [f.result() for f in pending]


def exercise(keys):
    rows = []
    for _ in range(3):
        time.sleep(2)
        guard()
        rows.append(online.sample(epoch))
    pair = p.owners(list(keys))
    assert ready(rows) and drain.paired(keys, pair, coords | {target})
    assert cart_for(pair, target) == cart and rows[-1]["storage"][target][1] > 0
    assert r.sql("select count(*) from receipts where sku like 'live-%'") != "0"
    assert acknowledged and drain.identities() == first and now() < 15
    guard()
    ident = db4(True)
    killed = now()
    print("kill", killed, ident)
    try:
        assert docker("kill", "--signal=KILL", ident) == ident
        print("offline", now())
        db4(False)
        assert inspect("db4")["State"]["ExitCode"] == 137
        for _ in range(5):
            time.sleep(3)
            guard()
            print("during", now(), g.get("storage", "readyz"))
            if now()-killed > 19:
                break
        time.sleep(max(0, killed+20-now()))
    finally:
        restored = now()
        print("restart", restored)
        docker("start", db4(False))
        db4(True)
        print("running", now())
    return killed, restored


def recover():
    rows = []
    deadline = time.monotonic()+120
    while time.monotonic() < deadline:
        guard()
        try:
            rows.append(online.sample(epoch))
        except (ValueError, AssertionError, subprocess.CalledProcessError, KeyError) as e:
            print("missing", repr(e))
            rows.clear()
        if ready(rows):
            print("recovered", now())
            return True
        time.sleep(3)
    return False


def audit():
    guard()
    code, output = durable_audit.audit()
    assert code == 0 and "durable OK" in output
    return int(re.search(r"durable OK events=(\d+)", output)[1])


def receipt_ids(receipts):
    committed = {row.split("|")[0] for row in receipts}
    assert sorted(k+"|1" for k in committed) == sorted(receipts)
    return committed


def verify(results, killed):
    count = audit()
    sql = "select sku,quantity from receipts where sku like 'live-%' order by sku"
    receipts = r.sql(sql).splitlines()
    print("receipts", receipts)
    committed = receipt_ids(receipts)
    assert count == p.SEED+len(committed)
    assert committed <= {k for _, _, _, k, _ in results}
    replayed = []
    for _, b, status, k, result in results:
        if status != "ok":
            print("unknown outcome", k, status, "observed", k in committed)
            continue
        assert k in committed
        if b < killed:
            replay = drain.post(1, "AddItem", cartId=cart, commandId=k, sku=k, quantity=1)
            print("replay", k, json.dumps(replay))
            assert result == replay
            replayed.append(result["token"])
    assert replayed and len(set(replayed)) == len(replayed) < len(committed)
    expected = baseline | {k: 1 for k in committed}
    for i in range(2):
        assert drain.post(i, "GetCart", cartId=cart)["lines"] == expected
        total = drain.post(i, "GetTotals", cartId=cart)["items"]
        print("latest", i, total)
        assert total == sum(expected.values())
    assert audit() == count and r.sql(sql).splitlines() == receipts


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 2:
        raise SystemExit("python3 -B -u live_recovery.py BUILD")
    import os
    assert not os.getenv("DOCKER_HOST")
    assert docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}").startswith("unix:///")
    r.local = Path(sys.argv[1]).resolve()
    assert shutil.disk_usage(".").free >> 30 >= 16
    signal.signal(signal.SIGALRM, lambda *_: sys.exit("trial timeout"))
    signal.alarm(540)
    epoch = time.time()
    try:
        setup()
        first = drain.identities()
        print("fixed", first)
        target = r.base+"16:4500"
        coords = set(r.cluster.split("@")[1].split(","))
        cart, keys = seed()
        baseline = drain.post(0, "GetCart", cartId=cart)["lines"]
        print("cart", cart, sum(baseline.values()))
        origin = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(1) as worker:
            future = worker.submit(drive)
            killed, restored = exercise(keys)
            healthy = recover()
            results = future.result()
        for lo, hi in ((0, killed), (killed, restored), (restored, now()+1)):
            print("window", lo, hi, window([v[:3] for v in results], lo, hi))
        verify(results, killed)
        print("fixed end", drain.identities())
        assert first == drain.identities() and healthy
        assert drain.paired(keys, p.owners(list(keys)), coords | {target})
        print("verified", g.get("storage", "readyz"))
    finally:
        signal.alarm(0)
        cleanup()
        trial.space()
