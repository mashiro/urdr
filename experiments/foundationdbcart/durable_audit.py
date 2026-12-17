"""Post-load checks for disposable local trials only."""

import re
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import arrivals
import local_commit as trial
import read_run
import run as r


def verdict(load, status, output, counter):
    matches = re.findall(r"^durable OK events=([1-9][0-9]*)$", output, re.M)
    if status or len(matches) != 1:
        print("durable audit failed or incomplete")
        return load or 1
    delta = int(matches[0]) - counter
    print("gateway events", counter, "undercount", max(delta, 0), "overcount", max(-delta, 0))
    return load or int(delta < 0)


def audit():
    read_run.guard()
    start = time.monotonic()
    result = subprocess.run([
        "docker", "run", "--pull=never", "--rm", "--network", r.net,
        "--memory", "512m", "--cpus", "2", "-e", "LOCAL_DURABLE=1",
        "-v", f"{r.local}/check:/check:ro", r.image, "sh", "-ec",
        f"echo {r.cluster} >/tmp/fdb.cluster; exec /check -test.v "
        "-test.timeout=90s -test.run=^TestLocalDurable$",
    ], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    print(result.stdout, "audit wall seconds", round(time.monotonic() - start, 3))
    read_run.guard()
    return result.returncode, result.stdout


def expect_failure(reason):
    status, output = audit()
    if not status or reason not in output or "durable OK" in output:
        raise RuntimeError("expected " + reason)


def fault():
    trial.fault(before_restart=lambda: expect_failure("drain timeout"))
    if r.sql("show fsync;show synchronous_commit") != "on\non":
        raise RuntimeError("unsafe SQL settings")
    status, output = audit()
    if verdict(0, status, output, trial.get()["events"]) or "durable OK events=1\n" not in output:
        raise RuntimeError("replay audit failed")
    # Mutate only this disposable database after the successful restart check.
    for change, reason in [
        ("update receipts set cart='other'", "receipt mismatch"),
        ("update receipts set cart='cart'; update totals set items=2", "total mismatch"),
        ("update totals set items=1; update progress set received=0", "progress mismatch"),
    ]:
        print(r.sql(change))
        expect_failure(reason)
    return 0


def load_command(args):
    cmd = arrivals.command(args, 60)
    index = cmd.index("grafana/k6:2.4.0")
    script = Path("audit_failure.js").resolve()
    return [*cmd[:index], "-v", f"{script}:/failure.js:ro", *cmd[index:-1], "/failure.js"]


def post_load(code):
    print("load exit", code, flush=True)
    try:
        status, output = audit()
        return verdict(code, status, output, trial.get()["events"])
    except Exception as exc:
        if not code:
            raise
        print("audit failed", exc, file=sys.stderr)
        return code


def load(medium):
    trial.postgres()
    trial.role("storage")
    time.sleep(3)
    trial.role("subscriber")
    time.sleep(2)
    if r.sql("show fsync;show synchronous_commit") != "on\non":
        raise RuntimeError("unsafe SQL settings")

    command = (lambda args: arrivals.command(args, 60)) if medium else load_command
    probe = SimpleNamespace(command=command, snapshot=trial.get)
    result = trial.stage(0, 160, 4, 30 if medium else 3, probe, read_run.guard_load,
                         audit_failure=True, post_load=post_load)
    if not medium and not result:
        raise RuntimeError("expected threshold failure")
    return result


if __name__ == "__main__":
    if not __debug__ or sys.argv[1:] not in (["fault"], ["threshold"], ["medium"]):
        raise SystemExit("Use normal Python and fault, threshold or medium")
    trial.space()
    print("network", r.net, flush=True)
    try:
        r.setup(1)
        read_run.guard()
        sys.exit(fault() if sys.argv[1] == "fault" else load(sys.argv[1] == "medium"))
    finally:
        r.cleanup()
        trial.space()
