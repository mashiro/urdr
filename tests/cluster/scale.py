"""Open-loop benchmark for the standalone cart demo. See docs/CLUSTER_SCALING.md."""
import argparse
import collections
import concurrent.futures
import http.client
import json
import math
import os
import pathlib
import random
import subprocess
import tempfile
import threading
import time
import uuid

import run as demo


def point(value):
    count, quota, offered = value.split(":")
    n, cpu, rate = int(count), float(quota), int(offered)
    if n not in (1, 2, 4) or cpu not in (.5, 2/n) or rate <= 0:
        raise ValueError(value)
    return n, cpu, rate


def sustainable(r):
    return (r["success"] == r["rate"] * r["seconds"]
            and r["elapsed"] <= r["seconds"] / .99
            and r["dispatch99"] <= 10 and r["p95"] <= 100
            and r["delivery"] <= 2000 and r["drain"] <= 5
            and max(r["backlog"]) <= r["rate"]
            and r["backlog"][-1] - r["backlog"][0] <= r["rate"] / 2)


def verify(expected, actual):
    if sorted(expected) != sorted(actual):
        raise ValueError(f"ledger mismatch: expected {len(expected)}, got {len(actual)}")


def percentile(values, p):
    return sorted(values)[math.ceil(len(values)*p/100)-1]


def setup(n, cpu, directory):
    dbs = [f"db-{i+1}" for i in range(n)]
    services = {}
    for name in dbs:
        spec = dict(cpus=cpu, mem_limit=f"{int(cpu*768)}m")
        if name not in ("db-1", "db-2"):
            spec["extends"] = {"file": "compose.yaml", "service": "db-1"}
        services[name] = spec
    for name in ["projection", "directory", "gateway", "server", "replica", *demo.apps]:
        spec = dict(cpus=1, mem_limit="384m")
        if name in ("server", "replica"):
            spec["environment"] = {f"DATABASE_{i}_URL":
                                   f"postgres://postgres:demo@db-{i}/postgres?sslmode=disable&connect_timeout=2"
                                   for i in (3, 4)}
        services[name] = spec
    override = pathlib.Path(directory, "scale.json")
    override.write_text(json.dumps({"services": services}))
    demo.compose.extend(["-f", str(override)])
    demo.dc("up", "-d", "--wait", "directory", "projection", *dbs)
    demo.sql("projection", """create table lines(pos text primary key,cart text,version bigint,
             quantity int,lag_ms numeric,received timestamptz default clock_timestamp(),unique(cart,version))""")
    demo.dc("up", "-d", "server")
    demo.until(lambda: "moving=0" in demo.admin("status"))
    demo.dc("up", "-d", "replica")
    for i in range(2, n+1):
        demo.admin("add", f"db-{i}", "--dsn-env", f"DATABASE_{i}_URL")
        demo.until(lambda: demo.admin("status").count(f"buckets={12//i} moving=0") == i)
    for db in dbs:
        verify([str(12//n)], [demo.sql(db, "select count(*) from urdr_partitions where state='active'")])
    demo.dc("up", "-d", "gateway", *demo.apps)
    for app in demo.apps:
        demo.urls[app] = "http://" + demo.dc("port", app, "8080")
        demo.until(lambda: demo.request(app, "state", cart="0") == "0 0")
    return dbs


def drive(rate, seconds, prefix, workers):
    carts = list(range(1024))
    random.Random(218).shuffle(carts)
    local = threading.local()

    def post(i):
        app = demo.apps[(i + i//len(carts)) % 2]
        cart, qty = carts[i % len(carts)], i % 3 + 1
        if not hasattr(local, "clients"):
            local.clients = {}
        if app not in local.clients:
            local.clients[app] = http.client.HTTPConnection(demo.urls[app][7:], timeout=12)
        client = local.clients[app]
        before = time.monotonic()
        try:
            client.request("POST", f"/add?cart={cart}&id={prefix}{i}&n={qty}", b"")
            response = client.getresponse()
            body = response.read().decode().strip()
            if response.status == 200:
                version, token = body.split()
                row, err = f"{cart}|{version}|{token}|{qty}", ""
            else:
                row, err = "", body
        except (OSError, http.client.HTTPException) as e:
            client.close()
            row, err = "", type(e).__name__
        return row, err, (time.monotonic()-before)*1000, (before-start-i/rate)*1000

    with concurrent.futures.ThreadPoolExecutor(workers) as pool:
        jobs = []
        start = time.monotonic()
        for i in range(rate*seconds):
            delay = start + i/rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            jobs.append(pool.submit(post, i))
        results = [j.result() for j in jobs]
        elapsed = max(seconds, time.monotonic()-start)
    rows = [row for row, *_ in results if row]
    lat = [ms for row, _, ms, _ in results if row]
    return rows, dict(rate=rate, seconds=seconds, success=len(rows), elapsed=elapsed,
                      errors=collections.Counter(e for _, e, *_ in results if e),
                      dispatch99=percentile([x[-1] for x in results], 99),
                      **{f"p{p}": percentile(lat, p) for p in (50, 95, 99)})


def drain(dbs):
    start = time.monotonic()
    demo.until(lambda: demo.admin("status").count('subscriber="lines" lag=0 ') == len(dbs), 120)
    return time.monotonic()-start


def check(dbs, warm, rows, r):
    lines = demo.sql("projection", """select cart,version,pos,quantity,lag_ms,
                     extract(epoch from received) from lines""").splitlines()
    verify(warm+rows, [line.rsplit("|", 2)[0] for line in lines])
    measured = set(rows)
    times = []
    for line in lines:
        key, lag, end = line.rsplit("|", 2)
        if key in measured:
            times.append((float(end)-float(lag)/1000, float(end), float(lag)))
    r["delivery"] = percentile([x[2] for x in times], 95)
    start = min(times)[0]
    r["backlog"] = [sum(a <= start+t < b for a, b, _ in times)
                    for t in (r["seconds"]*i/4 for i in range(1, 5))]
    events = []
    r["writes"] = []
    for db in dbs:
        data = demo.sql(db, """select stream_id,case when token=shard||':'||seq then version end
                        from urdr_events full join urdr_commands using(stream_id,version)""").splitlines()
        events.extend(data)
        r["writes"].append(sum(not row.endswith("|1") for row in data))
    verify(["|".join(x.split("|")[:2]) for x in warm+rows], events)
    log = demo.rpc_log()
    commits = collections.Counter(line.split()[-1] for line in log if "/CommitDecision 200 " in line)
    if len(commits) != 2 or not all(r["writes"]):
        raise ValueError((commits, r["writes"]))
    r["servers"] = list(commits.values())
    r["extra"] = sum("/CommitDecision " in line for line in log) - len(rows)
    r["retries"] = sum("/LookupDecision " in line for line in log) - r["rate"]*r["seconds"]
    r["pass"] = sustainable(r)


def monitor(dbs, seconds):
    query = """select count(*),coalesce(string_agg(coalesce(wait_event,'running'),',')
        filter(where state='active'),'') from pg_stat_activity
        where backend_type='client backend' and pid<>pg_backend_pid()"""
    jobs = {}
    names = [*dbs, "directory", "projection", "left", "right", "server", "replica", "gateway"]
    containers = dict(line.split() for line in demo.dc("ps", "--format", "{{.Service}} {{.ID}}").splitlines())
    for service in names:
        probe = 'psql -XAtU postgres -c "$1"' if service in [*dbs, "directory", "projection"] else "echo '0|'"
        script = f"""cd /sys/fs/cgroup
        for i in $(seq 1 {seconds//2+1}); do
            awk '/^cpu / {{printf "%.0f|%.0f|",$2+$3+$4+$7+$8+$9,$5+$6}}' /proc/stat
            awk '/^usage_usec |^nr_throttled / {{printf "%s|",$2}}' cpu.stat
            tr '\\n' '|' < memory.current
            {probe}
            sleep 2
        done"""
        jobs[service] = subprocess.Popen(["docker", "exec", containers[service],
                                          "sh", "-ec", script, "probe", query],
                                         stdout=subprocess.PIPE, text=True)
    return jobs


def resources(jobs, seconds):
    for service, job in jobs.items():
        samples = [line.split("|") for line in job.communicate(timeout=10)[0].splitlines()]
        if job.returncode or len(samples) != seconds//2+1:
            raise RuntimeError(service)
        busy, idle, usage, throttled, memory, connections, active = zip(*samples)
        work = int(busy[-1])-int(busy[0])
        yield service, dict(cores=(int(usage[-1])-int(usage[0]))/1e6/seconds,
                            busy=work/(work+int(idle[-1])-int(idle[0])),
                            throttled=int(throttled[-1])-int(throttled[0]),
                            mib=max(map(int, memory))//2**20, clients=max(map(int, connections)),
                            waits=collections.Counter(w for row in active for w in row.split(",") if w))


def trial(n, cpu, rate, seconds, directory, workers):
    dbs = setup(n, cpu, directory)
    warm, _ = drive(128, 8, "warm", workers)
    verify([1024], [len(warm)])
    drain(dbs)
    demo.dc("exec", "-T", "gateway", "truncate", "-s", "0", "/tmp/rpc.log")
    jobs = monitor(dbs, seconds)
    start = time.time()
    used = time.process_time()
    rows, result = drive(rate, seconds, "run", workers)
    result.update(n=n, cpu=cpu, workers=workers, start=start, generator=(time.process_time()-used)/seconds,
                  drain=drain(dbs))
    result["resources"] = dict(resources(jobs, seconds))
    check(dbs, warm, rows, result)
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("points", nargs="+", type=point, help="members:cpu-per-member:rate")
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--workers", type=int, default=96)
    args = parser.parse_args()
    if args.seconds < 2 or args.seconds % 2 or args.workers < 1:
        parser.error("use a positive even duration and at least one worker")
    base = demo.compose[:-2]  # Replace run.py's project name for each trial.
    with tempfile.TemporaryDirectory(prefix=demo.project) as directory:
        os.environ.update(URDR_DEMO_BIN=directory, URDR_DISABLE_CACHE="0")
        demo.build()
        for n, cpu, rate in args.points:
            demo.compose[:] = base + ["-p", "scale-" + uuid.uuid4().hex]
            try:
                trial(n, cpu, rate, args.seconds, directory, args.workers)
            finally:
                demo.dc("down", "-v", "-t", "1")
