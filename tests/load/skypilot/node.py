"""Keep a host Collector alongside each workload until the workload finishes."""

import os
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


def start_collector(role):
    endpoint = os.getenv("HOST_OTLP")
    if not endpoint:
        return None
    if endpoint == "self":
        endpoint = os.environ["SKYPILOT_NODE_IPS"].split()[0] + ":4317"
    wait_receiver(endpoint)
    host = f"{role}-{os.environ['SKYPILOT_NODE_RANK']}"
    env = {
        "HOME": os.environ["HOME"],
        "PATH": os.environ["PATH"],
        "HOST_OTLP": endpoint,
        "OTEL_RESOURCE_ATTRIBUTES": f"service.name=urdr-host,service.instance.id={host},host.name={host},urdr.load.role={role}",
    }
    subprocess.run(["./otelcol", "validate", "--config=collector.yaml"], env=env, check=True)
    return subprocess.Popen(["./otelcol", "--config=collector.yaml"], env=env)


def stop(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=40)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise
    if child.returncode:
        raise subprocess.CalledProcessError(child.returncode, child.args)


def supervise(role, output):
    output.mkdir(mode=0o700)
    if role != "k6":
        # Preserve the original job's rank order even if exec runs elsewhere.
        ips = " ".join(os.environ["SKYPILOT_NODE_IPS"].split())
        (output / "ips.txt").write_text(f"URDR_IPS {ips}\n")
    with ExitStack() as stack:
        # Stop each host Collector before its OTLP receiver. On workload
        # nodes, keep the Collector running until the workload has exited.
        if role == "otelop":
            child = subprocess.Popen(["bash", "run.sh"])
            stack.callback(stop, child)
        collector = start_collector(role)
        if collector:
            stack.callback(stop, collector)
        if role != "otelop":
            child = subprocess.Popen(["bash", "run.sh"])
            stack.callback(stop, child)
        while child.poll() is None and not (output / "stop").exists():
            if collector and collector.poll() is not None:
                raise RuntimeError("Host Collector exited early")
            time.sleep(0.5)
    (output / "done").touch()


if __name__ == "__main__":
    results = Path.home() / "urdr-results"
    try:
        supervise(os.environ["LOAD_ROLE"], results)
    except Exception:
        (results / "failed").touch()
        raise
