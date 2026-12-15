"""Keep the SkyPilot job alive while mise manages this host's services."""

import json
import os
import signal
import socket
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path


def wait_receiver(endpoint):
    host, port = endpoint.split(":")
    deadline = time.monotonic() + 300
    while True:
        try:
            socket.create_connection((host, int(port)), timeout=2).close()
            return
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def daemons(*args):
    subprocess.run(["mise", "daemons", *args], check=True)


def stop(name, output):
    daemons("stop", name)
    if not (output / f"{name}.flushed").is_file():
        raise RuntimeError(f"{name} did not shut down cleanly")


def check_running(names):
    if not names:
        return
    rows = json.loads(subprocess.check_output(["mise", "daemons", "ls", "--json"]))
    running = {row["name"] for row in rows if row["status"] == "running"}
    missing = set(names) - running
    if missing:
        raise RuntimeError(f"Daemons exited early: {sorted(missing)}")


def generate(names):
    # k6 is a finite job. Preserve its exit code and partial summary.
    with subprocess.Popen(["bash", "run.sh"], start_new_session=True) as child:
        try:
            while child.poll() is None:
                check_running(names)
                try:
                    child.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    pass
            if child.returncode:
                raise subprocess.CalledProcessError(child.returncode, child.args)
        finally:
            if child.poll() is None:
                # The readiness barrier runs before Bash replaces itself with k6.
                os.killpg(child.pid, signal.SIGTERM)
                try:
                    child.wait(timeout=40)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)


def supervise(role, output):
    ips = os.environ["SKYPILOT_NODE_IPS"].split()
    rank = int(os.environ["SKYPILOT_NODE_RANK"])
    os.environ["NODE_IP"] = ips[rank]
    if role == "db":
        os.environ.update(PGHOST=os.environ["HOME"], PGPORT="55432", PGUSER="postgres")
    names = [] if role == "k6" else [role]
    if endpoint := os.getenv("HOST_OTLP"):
        if role == "otelop":
            os.environ["HOST_OTLP"] = f"{ips[0]}:4317"
            names.append("collector")
        else:
            wait_receiver(endpoint)
            names.insert(0, "collector")
    with ExitStack() as stack:
        if names:
            # Each job has a private pitchfork supervisor. Register cleanup
            # before start so partial starts and interruptions drain too.
            stack.callback(subprocess.run, ["pitchfork", "supervisor", "stop"], check=True)
            for name in names:
                stack.callback(stop, name, output)
            daemons("start", names[-1], "--quiet")
            check_running(names)
        if role == "db":
            for db in (["directory", "reports", "events"] if rank == 0 else ["events"]):
                subprocess.run(["createdb", db], check=True)
        if role == "k6":
            generate(names)
        else:
            (output / "ips.txt").write_text(f"URDR_IPS {' '.join(ips)}\n")
            while not (output / "stop").exists():
                time.sleep(1)
                check_running(names)
        check_running(names)


def interrupt(signum, _frame):
    signal.signal(signum, signal.SIG_IGN)
    # Timed subprocess waits can catch OSError, including InterruptedError.
    raise RuntimeError(f"Signal {signum}")


if __name__ == "__main__":
    results = Path(os.environ["LOAD_OUTPUT"])
    results.mkdir(mode=0o700)
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(sig, interrupt)
    try:
        supervise(os.environ["LOAD_ROLE"], results)
    except BaseException:
        (results / "failed").touch()
        raise
    (results / "done").touch()
