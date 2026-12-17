"""Disposable internal-network read experiment, one invocation per cluster."""

import argparse
import shutil
import subprocess
import time
from contextlib import redirect_stdout
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import app_budget
import local_commit as experiment
import read_pages
import run as r
import windows_run


def guard():
    memory = experiment.docker(
        "exec", r.net + "db1", "sh", "-ec",
        "grep MemAvailable /proc/meminfo; grep full /proc/pressure/memory",
    )
    free = shutil.disk_usage(".").free >> 30
    if not read_pages.safe(memory, free):
        raise RuntimeError("Stopped for resource pressure")


def command(args):
    return windows_run.command([*args[:2], "--name", r.net + "load", *args[2:]])


def guard_load():
    try:
        guard()
    except Exception:
        subprocess.run(["docker", "rm", "-f", r.net + "load"], check=False,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        raise


def run(mode, build):
    r.local = build.resolve()
    if not __debug__ or not (r.local / "service.go").exists():
        raise ValueError("Use the reads build and normal Python")
    experiment.space()
    try:
        with redirect_stdout(None):
            r.setup(3)
        guard()
        if mode == "test":
            print(r.docker(
                "run", "--rm", "--network", r.net, "-v", f"{r.local}:/trial:ro",
                r.image, "sh", "-ec",
                f"echo {r.cluster} >/tmp/fdb.cluster; exec /trial/check -test.v",
            ))
            return
        print("policy", mode)
        experiment.postgres()
        experiment.role("storage", extra_env=("-e", "READ_OVERLAP=" + str(int(mode == "B"))))
        time.sleep(3)
        experiment.role("subscriber")
        time.sleep(2)
        r.metrics = experiment.get
        if r.sql("show fsync;show synchronous_commit").splitlines() != ["on", "on"]:
            raise ValueError("SQL durability disabled")
        print("on\non")
        probe = SimpleNamespace(command=command, snapshot=windows_run.snapshot)
        stage = partial(experiment.stage, probe=probe, guard=guard_load)
        for i, (idle, vus) in enumerate(app_budget.schedule("read-pages")):
            guard()
            windows_run.with_pressure(stage, i, idle, vus, 30 if i else 10)
    finally:
        r.cleanup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["test", "A", "B"])
    parser.add_argument("build", type=Path)
    args = parser.parse_args()
    run(args.mode, args.build)
