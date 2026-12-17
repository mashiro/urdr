"""One disposable control or live join. Run beside online.js."""
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

import durable_audit
import gateway_arrivals as g
import local_commit as trial
import read_run
import run as r
import windows_run


# The source in s1.<source>.<event> is the encoded hexadecimal FDB stamp.
LAG = """
with ranked as (
    select lag_ms, count(*) filter(where sku <> '') over (
        order by decode(split_part(position, '.', 2) || '=', 'base64')
    ) n
    from receipts
    where cart not in (select cart from receipts where sku = 'retry')
)
select case when n <= 6000 then 1 when n <= 9750 then 2 else 3 end phase,
       count(*), percentile_cont(array[.95, .99]) within group(order by lag_ms)
from ranked group by 1 order by 1
"""


def settled(samples):
    return len(samples) >= 3 and bool(samples[-1]["roles"]) and all(
        s["roles"] == samples[-1]["roles"] and s["full"] and s["health"] == "healthy"
        and s["moving"].get("in_queue_bytes") == s["moving"].get("in_flight_bytes") == 0
        for s in samples[-3:])


def status():
    raw = r.cli("status json")
    c = json.loads(raw[raw.index("{"):])["cluster"]
    cfg = c["configuration"]
    assert cfg["coordinators_count"] == 3 and cfg["redundancy_mode"] == "double"
    assert cfg["storage_engine"] == cfg["log_engine"] == "ssd-2"
    data = c.get("data", {})
    roles, storage = {}, {}
    for p in c["processes"].values():
        addr = p["address"]
        roles[addr] = sorted(x["role"] for x in p.get("roles", []))
        for x in p.get("roles", []):
            if x["role"] == "storage":
                storage[addr] = [x.get("stored_bytes"), x.get("total_queries", {}).get("counter"),
                                 x.get("mutation_bytes", {}).get("counter"), x["id"]]
    return dict(roles=roles, storage=storage, full=c.get("full_replication"),
                health=data.get("state", {}).get("name"), moving=data.get("moving_data", {}),
                partitions=data.get("partitions_count"), logical=data.get("total_kv_size_bytes"),
                generation=c.get("generation"), tolerance=c.get("fault_tolerance"),
                connection=c.get("connection_string"))


def sample(epoch):
    read_run.guard()
    available = int(r.docker("exec", r.net+"db1", "grep", "MemAvailable", "/proc/meminfo").split()[1])
    s = status()
    s.update(time=round(time.time()-epoch, 3), psi=windows_run.pressure(),
             available=available//1024, free=shutil.disk_usage(".").free >> 20,
             gateway=g.get("storage", "readyz"),
             receipts=int(r.sql("select count(*) from receipts")))
    print("sample", json.dumps(s), flush=True)
    return s


TIMES = (*range(1, 40, 3), 40, *range(42, 65, 3), 65, 69, 73, 77, 79)


def load(join, *, rate=150, seconds=80, intervention=40, late=65, times=TIMES, gate=None):
    cmd = g.command(0, rate, seconds)
    i = cmd.index("grafana/k6:2.4.0")
    cmd[i:i] = ["-v", f"{Path('online.js').resolve()}:/online.js:ro"]
    cmd[-1:] = ["-e", f"INTERVENTION={intervention}", "-e", f"LATE={late}", "/online.js"]
    print("load", r.net, join, flush=True)
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as proc:
        try:
            for line in proc.stdout:
                print(line, end="", flush=True)
                match = re.search(r"epoch=(\d+)", line)
                if match:
                    epoch = int(match[1])/1000
                    break
            else:
                raise RuntimeError("no start")
            samples = []
            for t in times:
                time.sleep(max(0, epoch+t-time.time()))
                if t == intervention and gate and not gate(samples):
                    raise RuntimeError("placement not ready at intervention")
                if t == intervention and join:
                    print("start db4", time.time()-epoch, flush=True)
                    r.db(4)
                samples.append(sample(epoch))
            output = proc.communicate(timeout=12)[0]
            print(output, "exit", proc.returncode, flush=True)
            print("stable tail", settled(samples))
            return proc.returncode, output
        finally:
            if proc.poll() is None:
                subprocess.run(["docker", "rm", "-f", r.net+"load"], check=False)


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
        first = g.resources()
        code, output = load(join)
        last = g.resources()
        print("usage", json.dumps(g.usage(first, {k:last[k] for k in first})))
        print("end", g.get("storage", "readyz"))
        try:
            g.replay()
        finally:
            audit, result = durable_audit.audit()
        counters = g.counters(["storage"])
        print("lag", r.sql(LAG))
        print("final", counters)
        summary = json.loads(re.search(r"^summary (.+)$", output, re.M)[1])
        expected = 3 + sum(v["passes"] for k,v in summary.items() if ",check:" in k)
        assert audit == 0
        g.verify(counters, expected, result)
        return code
    finally:
        r.cleanup()
        trial.space()


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3 or sys.argv[2] not in ("control", "join"):
        raise SystemExit("python3 online.py BUILD control|join")
    r.local = Path(sys.argv[1]).resolve()
    sys.exit(run(sys.argv[2] == "join"))
