"""Run one role on a fresh Linux node and sample host CPU until it exits."""

import os
import socket
import subprocess
import time
from pathlib import Path
from urllib.parse import urlparse


def wait_receiver(endpoint):
    url = urlparse(endpoint)
    deadline = time.monotonic() + 300
    while True:
        try:
            socket.create_connection((url.hostname, url.port), timeout=2).close()
            return
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def cpu():
    # Exclude guest times already included in user and nice.
    with open("/proc/stat") as stats:
        ticks = list(map(int, stats.readline().split()[1:9]))
    return sum(ticks), ticks[3] + ticks[4]


def supervise(role, output):
    output.mkdir(mode=0o700)
    if role == "app" and os.getenv("OTEL_SDK_DISABLED") == "false":
        wait_receiver(os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"])
    with (output / "cpu.csv").open("w", buffering=1) as log:
        print("unix_seconds,busy_percent", file=log)
        total, idle = cpu()
        child = subprocess.Popen(["bash", "run.sh"])
        while True:
            try:
                code = child.wait(timeout=1)
                break
            except subprocess.TimeoutExpired:
                current, resting = cpu()
                if current > total:
                    busy = 100 * (1 - (resting - idle) / (current - total))
                    print(f"{time.time():.3f},{busy:.2f}", file=log)
                total, idle = current, resting
            if (output / "stop").exists():
                child.terminate()
                code = child.wait(timeout=40)
                break
    if code:
        raise SystemExit(code)
    (output / "done").touch()


if __name__ == "__main__":
    supervise(os.environ["LOAD_ROLE"], Path.home() / "urdr-results")
