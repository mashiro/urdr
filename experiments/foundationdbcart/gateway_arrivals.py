"""Local, internal-network, fixed-budget gateway comparison."""

import json
import math
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path

import app_windows
from app_budget import APP, OPS
from app_windows import line
import arrivals
import durable_audit
import local_commit as trial
import read_run
import run as r
import windows_run


def instrument(out):
    app_windows.instrument(out)
    src = Path("_probe/spot.go").read_text()
    src = src.replace("Calls, Nanoseconds int64", "Calls, Nanoseconds int64\n Samples []int64")
    src = src.replace("op.Calls++", "op.Calls++\n op.Samples = append(op.Samples, elapsed)")
    (out / "probe.go").write_text(src)
    overlay = out / "overlay.json"
    overlay.write_text(overlay.read_text().replace(
        "/repo/experiments/foundationdbcart/_probe/spot.go", "/out/probe.go"))


def stats(groups):
    values = sorted(x for group in groups for x in group)
    n = len(values)
    return [n, sum(values)/n/1e6, *(values[math.ceil(n*q/100)-1]/1e6 for q in (95, 99))]


def delta(before, after):
    changes = [b-a for a, b in zip(before, after, strict=True)]
    if min(changes) < 0:
        raise ValueError("counter decreased")
    return changes


def verify(events, expected, output):
    if sum(events) != expected or re.findall(r"^durable OK events=(\d+)$", output, re.M) != [str(expected)]:
        raise ValueError("event count mismatch")


def get(role, path):
    return json.loads(r.docker("exec", r.net+role, "curl", "-fsS", "--max-time", "5",
                               "http://127.0.0.1:8080/"+path))


def snapshots(roles):
    return [get(role, "bench") for role in roles]


def measure(before, after, ops):
    result = {}
    for op in ops:
        groups = []
        for a, b in zip(before, after, strict=True):
            start = a.get(op, {}).get("Calls", 0)
            group = b[op]["Samples"][start:]
            assert len(group) == b[op]["Calls"] - start
            groups.append(group)
        result[op] = stats(groups)
    return result


def resources():
    result = {}
    for name in r.names:
        data = r.docker("exec", name, "sh", "-ec",
                        "cd /sys/fs/cgroup; cat cpu.stat; cat memory.current memory.peak")
        result[name[len(r.net):]] = (time.monotonic(), app_windows.cpu(data),
                                     *map(int, data.splitlines()[-2:]))
    return result


def usage(first, last):
    result = {}
    for role, (end, cpu, current, peak) in last.items():
        start, old, *_ = first[role]
        diff = app_windows.throttle(old, cpu)
        result[role] = [round(diff["usage_usec"]/(end-start)/1e6, 4),
                        round(diff["period_pct"] or 0, 2), diff["throttled_usec"],
                        current >> 20, peak >> 20]
    return result


def command(index, rate, seconds):
    cmd = arrivals.command(trial.k6_command(index, 64, seconds), rate)
    cmd[cmd.index("APP_IPS=api")] = "APP_IPS=api0 api1"
    wrapper = cmd.index(windows_run.WRAPPER)
    cmd[wrapper] = windows_run.WRAPPER.replace('sample cpu_end', '''sample cpu_end
echo load_peak $(cat /sys/fs/cgroup/memory.peak)
echo load_end $(cut -d' ' -f1 /proc/uptime)''').replace(
        "sample cpu_start", "echo load_start $(cut -d' ' -f1 /proc/uptime)\nsample cpu_start")
    cmd[2:2] = ["--memory", "512m"]
    return cmd


def stage(index, gateways, rate, seconds):
    apps = ["api0", "api1"]
    before = snapshots(apps+gateways)
    events = counters(gateways)
    cmd = command(index, rate, seconds)
    first = resources()
    psi = windows_run.pressure()
    available = []
    print("stage", index, rate, seconds, flush=True)
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as proc:
        while True:
            try:
                output, _ = proc.communicate(timeout=2)
                break
            except subprocess.TimeoutExpired:
                read_run.guard_load()
                available.append(int(r.docker("exec", r.net+"db1", "grep",
                                              "MemAvailable", "/proc/meminfo").split()[1]))
    print(output, flush=True)
    end = windows_run.pressure()
    last = resources()
    read_run.guard()
    if proc.returncode:
        raise RuntimeError(f"k6 failed with exit {proc.returncode}")
    dt = end["uptime"] - psi["uptime"]
    pressure = {k: round((end[k]-psi[k])/dt/10000, 3) for k in psi if k != "uptime"}
    for tag, snapshot in [("start", first), ("end", last)]:
        snapshot["k6"] = (float(line(output, "load_"+tag)), app_windows.cpu(line(output, "cpu_"+tag)),
                          0, int(line(output, "load_peak")))
    arrival = json.loads(line(output, "arrival"))
    n = rate*seconds
    assert arrivals.delivered(arrival, n)
    after = snapshots(apps+gateways)
    calls = measure(before[:2], after[:2], APP)
    calls.update(measure(before[2:], after[2:], OPS[4:]))
    per_gateway = {role: measure([a], [b], OPS[4:])
                   for role, a, b in zip(gateways, before[2:], after[2:], strict=True)}
    k = calls["CreateCart"][0]
    assert [calls[op][0] for op in OPS] == [k, n, n, n, n+k, n+k, 2*n]
    assert f"checks: {3*n+k} passed, 0 failed" in output
    counts = delta(events, counters(gateways))
    assert sum(counts) == n+k
    adds = delta(*[[s.get("AddItem", {}).get("Calls", 0) for s in data[:2]]
                   for data in (before, after)])
    print("summary", json.dumps(dict(rate=rate, calls=calls, adds=adds, events=counts,
                                     gateways=per_gateway,
                                     pressure=pressure, available=min(available)//1024,
                                     usage=usage(first, last))), flush=True)
    return n+k


def counters(gateways):
    return [get(role, "readyz")["events"] for role in gateways]


def replay(prefix=""):
    def post(i, op, **body):
        return json.loads(r.docker("exec", r.net+"api0", "curl", "-fsS", "--max-time", "5",
                                   "-H", "Content-Type: application/json", "-H",
                                   "Connect-Protocol-Version: 1", "-d", json.dumps(body),
                                   f"http://api{i}:8080/urdrtest.load.v1.LoadService/{op}"))

    cart = post(0, "CreateCart", commandId=prefix+"retry-create")["cartId"]

    def add(i, key):
        return post(i, "AddItem", cartId=cart, sku="retry", quantity=1, commandId=prefix+key)

    original = add(0, "retry-first")
    add(1, "retry-next")
    assert original["token"] and original == add(1, "retry-first")
    for i in range(2):
        assert post(i, "GetCart", cartId=cart)["lines"] == {"retry": 2}
        assert post(i, "GetTotals", cartId=cart)["items"] == 2
    print("replay OK")


def role(name, mode, cpu, memory, gateway, slots=None):
    r.start(name, cpu, memory, "-v", f"{r.local}/cart:/cart:ro",
            "-e", f"GOMAXPROCS={cpu if slots is None else slots}", "-e", "OTEL_SDK_DISABLED=true",
            "-e", f"GATEWAY=http://{gateway}:8080", r.image, "sh", "-ec",
            f"echo {r.cluster} >/tmp/fdb.cluster; exec /cart {mode}")


def run(arm):
    trial.space()
    print("arm", arm, r.net, flush=True)
    gateways = ["storage", "gw1"] if arm in ("smoke", "B") else ["storage"]
    try:
        r.setup(3)
        read_run.guard()
        trial.postgres()
        for name in gateways:
            role(name, "storage", 2//len(gateways), f"{768//len(gateways)}m", name)
        time.sleep(3)
        trial.role("subscriber")
        for i in range(2):
            role("api"+str(i), "api", 2, "384m", gateways[i%len(gateways)])
        time.sleep(2)
        read_run.guard()
        assert r.sql("show fsync;show synchronous_commit") == "on\non"
        schedule = [(100, 6), (200, 6)] if arm == "smoke" else [(100, 6), (100, 20), (200, 20)]
        total = 0
        for i, (rate, seconds) in enumerate(schedule):
            total += stage(i, gateways, rate, seconds)
        replay()
        status, output = durable_audit.audit()
        events = counters(gateways)
        print("final", events, flush=True)
        assert status == 0
        verify(events, total+3, output)
    finally:
        r.cleanup()
        trial.space()


def compare(a, b):
    if abs(a["lag"]-b["lag"]) > 5 or abs(a["fraction"]-b["fraction"]) > .01:
        raise ValueError("unmatched arrivals or create mix")
    ratio = b["read"]/a["read"]
    return 100*(ratio-1), ratio <= .95 and b["lookup"] < a["lookup"] and b["history"] < a["history"]


def fmt(values, digits=2):
    return "/".join(f"{x:.{digits}f}" for x in values)


def report(text):
    rows = []
    for label, block in zip(("A1", "B1", "B2", "A2"), text.split("\narm ")[1:], strict=True):
        assert block.startswith(label[0]+" ") and "replay OK" in block
        events = [0]*(1 if label.startswith("A") else 2)
        total = 3
        for i, (stage_text, rate) in enumerate(zip(block.split("\nstage ")[1:], (100, 100, 200), strict=True)):
            n = rate*(20 if i else 6)
            data = json.loads(line(stage_text, "summary"))
            load = json.loads(line(stage_text, "arrival"))
            assert arrivals.delivered(load, n) and load["rate"] == data["rate"] == rate
            calls = data["calls"]
            k = calls["CreateCart"][0]
            assert [calls[op][0] for op in OPS] == [k, n, n, n, n+k, n+k, 2*n]
            assert sum(data["adds"]) == n and sum(data["events"]) == n+k
            assert f"checks: {3*n+k} passed, 0 failed" in stage_text
            events = [x+y for x, y in zip(events, data["events"], strict=True)]
            total += n+k
            if i == 0:
                continue
            rpc = [calls[op] for op in OPS[4:]]
            read = sum(count*mean for count, mean, *_ in (rpc[0], rpc[2]))/n
            rows.append(dict(lag=load["lag99"], fraction=k/n, read=read,
                             lookup=rpc[0][1], history=rpc[2][1]))
            key = f"|{label}/{rate}|"
            print("load", key, fmt(data["adds"], 0), "|", k, "|",
                  fmt([load["lag95"], load["lag99"], load["worst"]]), "|",
                  round(1000*n/load["elapsed"], 2), "|")
            print("rpc", key, *(fmt(op[1:], 3)+" |" for op in rpc), f"{read:.3f}|")
            http = json.loads(line(stage_text, "http"))

            def timing(op):
                _, _, p95, p99, failures = line(stage_text, rf"64\s+{op}").split()
                assert failures == "0"
                return fmt([http[op]["duration"][1], float(p95[:-2]), float(p99[:-2])])

            print("http", key, *(timing(op)+" |" for op in APP))
            u = data["usage"]
            p = data["pressure"]
            roles = "api0 api1 storage gw1 subscriber db1 db2 db3 pg k6".split()
            print("cpu", key, *(f"{u[r][0]:.3f}|" if r in u else "–|" for r in roles))
            print("pressure", key, fmt([p["cpu_some"], p["io_full"], p["memory_full"]]),
                  "|", data["available"], "|", fmt([u[r][4] for r in roles if r in u], 0),
                  "|", ",".join(f"{r} {v[1]}% {v[2]}us" for r,v in u.items() if v[2] or v[1]) or "none", "|")
        final = json.loads(line(block, "final"))
        assert delta(events, final) == ([3] if len(events) == 1 else [2, 1])
        verify(final, total, block)
        print("audit", label, events, final, total)
    for i, j in ((0, 2), (1, 3), (6, 4), (7, 5)):
        print("pair", i, j, compare(rows[i], rows[j]))


if __name__ == "__main__":
    mode, path = sys.argv[1:]
    if __debug__ and mode == "report":
        report(Path(path).read_text())
        sys.exit()
    if not __debug__ or mode not in ("smoke", "ABBA"):
        raise SystemExit("Use smoke or ABBA and the gateway build path")
    r.local = Path(path).resolve()
    if not (r.local/"probe.go").is_file():
        raise SystemExit("Build with local-build.sh --gateway first")
    for arm in (["smoke"] if mode == "smoke" else mode):
        r.net = "uf"+uuid.uuid4().hex[:12]
        r.names.clear()
        r.volumes.clear()
        run(arm)
