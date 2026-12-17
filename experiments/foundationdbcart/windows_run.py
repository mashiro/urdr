"""Opt-in Docker runner for the instrumented local cart experiment."""

import argparse
import json
import re
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import app_windows
import future_app
import local_commit as experiment
import run as r

# k6 runs in a disposable container. Read its own cgroup before it exits.
WRAPPER = r"""
sample() {
    printf '\n%s' "$1"
    if test -r /sys/fs/cgroup/cpu.stat; then
        while read -r key value; do
            printf ' %s %s' "$key" "$value"
        done < /sys/fs/cgroup/cpu.stat
    else
        printf ' unavailable'
    fi
    printf '\n'
}
sample cpu_start
k6 "$@"
result=$?
sample cpu_end
exit "$result"
"""


def command(args):
    index = args.index("grafana/k6:2.4.0")
    if args[-1] != "/cart.js":
        raise ValueError("Expected the cart workload")
    script = Path("app_windows.js").resolve()
    return [
        *args[:index], "-v", f"{script}:/app_windows.js:ro",
        "--entrypoint", "/bin/sh", args[index], "-c", WRAPPER, "k6",
        *args[index + 1:-1], "/app_windows.js",
    ]


def snapshot():
    data = {"cpu": {}}
    for role in ("db1", "db2", "db3", "subscriber", "pg"):
        data["cpu"][role] = app_windows.cpu(experiment.docker(
            "exec", r.net + role, "sh", "-c", "cat /sys/fs/cgroup/cpu.stat 2>/dev/null || :",
        ))
    for layer, role in (("apps", "api"), ("rpc", "storage")):
        response = experiment.docker(
            "exec", r.net + role, "sh", "-ec",
            "curl -fsS http://127.0.0.1:8080/bench; cat /sys/fs/cgroup/cpu.stat 2>/dev/null || :",
        )
        summary, _, counters = response.partition("\n")
        data[layer] = [json.loads(summary)]
        data["cpu"][role] = app_windows.cpu(counters)
    return data


def pressure():
    result = experiment.docker(
        "exec", r.net + "db1", "sh", "-c",
        "cat /proc/uptime; grep -H total= /proc/pressure/cpu /proc/pressure/io "
        "/proc/pressure/memory 2>/dev/null || :",
    )
    totals = re.findall(r"/proc/pressure/(\w+):(\w+) .*total=(\d+)", result)
    return {"uptime": float(result.split()[0]), **{
        f"{resource}_{kind}": int(total) for resource, kind, total in totals}}


def with_pressure(stage, *args):
    first = pressure()
    stage(*args)
    last = pressure()
    seconds = last["uptime"] - first["uptime"]
    pct = {key: (last[key] - first[key]) / (seconds * 10000)
           for key in first.keys() & last.keys() if key != "uptime"}
    print("pressure_pct", json.dumps(pct), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("history", "fresh"))
    parser.add_argument("build", type=Path)
    parser.add_argument("--control", action="store_true", help="Use the phase-only build and original k6")
    args = parser.parse_args()
    r.local = args.build.resolve()
    if not __debug__ or not (r.local / "cart").is_file():
        parser.error("Use normal Python and provide a build directory")
    measured = (r.local / "main.go").exists()
    if measured == args.control:
        parser.error("The build directory does not match the measurement mode")
    stage = experiment.stage
    if measured:
        probe = SimpleNamespace(command=command, snapshot=snapshot)
        stage = partial(stage, probe=probe)
    future_app.main(args.mode == "fresh", stage=partial(with_pressure, stage))
