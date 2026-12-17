"""Run one fresh two-pair comparison series from the experiment directory."""

import subprocess
import sys
import threading
import time
from pathlib import Path

import run as r


def replicas(binary, active=2):
    r.start(
        "pg",
        1,
        "512m",
        "-e",
        "POSTGRES_PASSWORD=demo",
        "postgres:19.0",
        volume="/var/lib/postgresql",
    )
    for name in ["storage0", "storage1", "api0", "api1", "subscriber"]:
        env = {
            "GOMAXPROCS": 1,
            "GATEWAY": "http://storage"
            + str(int(name.endswith("1") and active == 2))
            + ":8080",
            "OTEL_SDK_DISABLED": "false",
            "OTEL_EXPORTER_OTLP_PROTOCOL": "http/protobuf",
            "OTEL_EXPORTER_OTLP_ENDPOINT": "http://host.docker.internal:4318",
            "OTEL_TRACES_SAMPLER": "traceidratio",
            "OTEL_TRACES_SAMPLER_ARG": "0.001",
            "OTEL_METRICS_EXPORTER": "none",
            "OTEL_LOGS_EXPORTER": "none",
        }
        role = name.rstrip("01")
        if role == "subscriber":
            env["DATABASE_URL"] = "postgres://postgres:demo@pg/postgres?sslmode=disable"
        r.start(
            name,
            1,
            "384m",
            "-v",
            f"{r.local}/{binary}:/cart:ro",
            "-p",
            "127.0.0.1::8080",
            "-p",
            "127.0.0.1::6060",
            *(flag for k, v in env.items() for flag in ("-e", f"{k}={v}")),
            r.image,
            "sh",
            "-ec",
            f"echo {r.cluster} >/tmp/fdb.cluster; exec /cart {role}",
        )
    time.sleep(3)


original = r.metrics


def combined():
    values = []
    for addr in gateways:
        r.storage = addr
        values.append(original())
    return {key: sum(m[key] for m in values) for key in values[0]}


def stage(vus, seconds):
    done = threading.Event()
    thread = threading.Thread(target=r.sample, args=(done,))
    thread.start()
    print("load", vus, seconds, time.time(), flush=True)
    try:
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--network",
                r.net,
                "--cpus",
                "2",
                "-v",
                f"{Path('../../tests/load/cart.js').resolve()}:/cart.js:ro",
                "grafana/k6:2.4.0",
                "run",
                "-q",
                "-e",
                "APP_IPS=api0 api1",
                "-e",
                "COMMAND_IDS=1",
                "-e",
                "ITEMS=10",
                "-e",
                "MODE=cart",
                "-e",
                f"VUS={vus}",
                "-e",
                f"DURATION={seconds}s",
                "/cart.js",
            ],
            check=True,
        )
    finally:
        print("end", time.time(), flush=True)
        done.set()
        thread.join()
    r.audit()


if __name__ == "__main__":
    try:
        r.setup(4)
        replicas(sys.argv[1])
        gateways = [r.endpoint("storage" + str(i)) for i in range(2)]
        r.metrics = combined
        print(
            r.net, combined(), r.sql("show fsync;show synchronous_commit"), flush=True
        )
        for arg in sys.argv[2:] or [
            "32:15",
            "32:60",
            "128:60",
            "256:60",
            "128:60",
            "256:60",
        ]:
            stage(*map(int, arg.split(":")))
    finally:
        r.cleanup()
