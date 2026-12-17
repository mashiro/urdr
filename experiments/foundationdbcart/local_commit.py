"""Offline Docker Desktop experiment. Run from experiments/foundationdbcart."""

import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

import run as r

docker = r.docker


def isolated(*args, **kwargs):
    if args[0] == "run":
        args = ("run", "--pull=never", *args[1:])
    if args[:2] == ("network", "create"):
        args = ("network", "create", "--internal", *args[2:])
    return docker(*args, **kwargs)


r.docker = isolated


def space():
    free = shutil.disk_usage(".").free >> 30
    print("free GiB", free)
    assert free >= 12


def get(path="readyz"):
    method = "POST" if path == "window" else "GET"
    return json.loads(
        docker(
            "exec",
            r.net + "storage",
            "curl",
            "-fsS",
            "-X",
            method,
            "http://127.0.0.1:8080/" + path,
        )
    )


def role(name, idle=160, extra_env=()):
    env = [
        "-e",
        "GOMAXPROCS=2",
        "-e",
        "OTEL_SDK_DISABLED=true",
        "-e",
        "LOCAL_PHASES=1",
        "-e",
        f"LOCAL_IDLE={idle}",
        *extra_env,
    ]
    if name == "subscriber":
        env += ["-e", "DATABASE_URL=postgres://postgres@pg/postgres?sslmode=disable"]
    r.start(
        name,
        2,
        "512m",
        "-v",
        f"{r.local}/cart:/cart:ro",
        *env,
        r.image,
        "sh",
        "-ec",
        f"echo {r.cluster} >/tmp/fdb.cluster; exec /cart {name}",
    )


def k6_command(i, vus, duration):
    return [
        "docker", "run", "--pull=never", "--rm", "--network", r.net, "--cpus", "2",
        "-v", f"{Path('../../tests/load/cart.js').resolve()}:/cart.js:ro",
        "grafana/k6:2.4.0", "run", "--no-usage-report", "-q",
        "-e", "APP_IPS=api", "-e", f"GENERATOR={i}", "-e", "COMMAND_IDS=1",
        "-e", f"VUS={vus}", "-e", f"DURATION={duration}s", "/cart.js",
    ]


def stage(i, idle, vus, duration, probe=None, guard=None, api_env=(), audit_failure=False,
          post_load=None):
    space()
    role("api", idle, extra_env=api_env)
    time.sleep(1)
    get("window")
    print("stage", i, idle, vus, duration)
    command = k6_command(i, vus, duration)
    if probe:
        command = probe.command(command)
        print("before", json.dumps(probe.snapshot()), flush=True)
    with subprocess.Popen(command) as proc:
        start = time.monotonic()
        while proc.poll() is None:
            time.sleep(3)
            if guard:
                guard()
            n = int(r.sql("select coalesce(max(received),0) from progress"))
            m = get()
            print(
                "sample",
                round(time.monotonic() - start, 1),
                m,
                "pending",
                m["events"] - n,
            )
        if not audit_failure:
            assert proc.returncode == 0
    if probe:
        print("after", json.dumps(probe.snapshot()), flush=True)
    if post_load is None:
        r.audit()
    print("window", json.dumps(get("window")))
    docker("rm", "-f", r.net + "api")
    r.names.remove(r.net + "api")
    if post_load is not None:
        return post_load(proc.returncode)
    if audit_failure:
        return proc.returncode


def postgres():
    r.start(
        "pg",
        1,
        "768m",
        "-e",
        "POSTGRES_HOST_AUTH_METHOD=trust",
        "postgres:19.0",
        volume="/var/lib/postgresql",
    )


def app():
    postgres()
    role("storage")
    time.sleep(3)
    role("subscriber")
    time.sleep(2)
    r.metrics = get
    print(r.sql("show fsync;show synchronous_commit"))
    stage(0, 160, 32, 10)
    for i, (idle, vus) in enumerate(
        [
            (160, 32),
            (160, 128),
            (160, 256),
            (320, 256),
            (320, 256),
            (160, 256),
            (160, 128),
            (160, 32),
        ],
        1,
    ):
        stage(i, idle, vus, 30)
    docker("kill", r.net + "subscriber")
    docker("start", r.net + "subscriber")
    time.sleep(2)
    r.audit()


def fault(binary="check", before_restart=None):
    postgres()
    r.start(
        "storage",
        2,
        "512m",
        "-v",
        f"{r.local}/{binary}:/check:ro",
        "-e",
        "LOCAL_FAULT=1",
        r.image,
        "sh",
        "-ec",
        f"echo {r.cluster} >/tmp/fdb.cluster; exec /check -test.run=^TestLocalFault$",
    )
    time.sleep(3)
    role("api")
    role("subscriber")
    time.sleep(2)
    print(r.sql("show fsync;show synchronous_commit"))

    def add():
        return json.loads(
            docker(
                "exec",
                r.net + "api",
                "curl",
                "-fsS",
                "--max-time",
                "10",
                "-H",
                "Content-Type: application/json",
                "-H",
                "Connect-Protocol-Version: 1",
                "-d",
                json.dumps(
                    {"cartId": "cart", "commandId": "same", "sku": "sku", "quantity": 1}
                ),
                "http://127.0.0.1:8080/urdrtest.load.v1.LoadService/AddItem",
            )
        )

    def wait_for(key):
        for _ in range(60):
            m = get()
            if m[key]:
                print(key, m)
                return m
            time.sleep(0.1)
        raise RuntimeError(key)

    def audit(acked):
        state = get("durable")
        print("FDB", state)
        assert state["head"] == 1
        assert state["cursor"] == (state["stamp"] if acked else "")
        position, stamp = r.sql(
            "select position,stamp from receipts cross join progress"
        ).split("|")
        print("SQL", position, stamp)
        assert (
            position
            == first["token"]
            == state["history"]
            == state["outcome"]
            == state["feed"]
        )
        assert stamp == state["stamp"]
        result = r.sql(
            "select count(*),sum(quantity),(select sum(items) from totals),(select received from progress) from receipts"
        )
        print("receipts,units,totals,received", result)
        assert result == "1|1|1|1"

    first = add()
    before = wait_for("blocked")
    assert before["acks"] == before["events"] == 0 and before["retries"] == 1
    assert before["phase"]["retry"]["Mean"] == 1 and before["phase"]["stamp"]["N"] == 0
    audit(False)
    if before_restart:
        before_restart()
    docker("kill", r.net + "subscriber")
    docker(
        "exec",
        r.net + "storage",
        "curl",
        "-fsS",
        "-X",
        "POST",
        "http://127.0.0.1:8080/release",
    )
    docker("start", r.net + "subscriber")
    after = wait_for("acks")
    second = add()
    print("same token", first.get("token") == second.get("token"))
    assert first["token"] and first == second and after["events"] == 0
    audit(True)


def burst():
    # Start immediately after configuration. Drain the durable feed only
    # after the original gateway exits, comparing with its saved counters.
    output = isolated(
        "run",
        "--rm",
        "--network",
        r.net,
        "--cpus",
        "3",
        "-e",
        "LOCAL_SWEEP=burst",
        "-v",
        f"{r.local}/check:/check:ro",
        r.image,
        "sh",
        "-ec",
        f"echo {r.cluster} >/tmp/fdb.cluster; exec /check -test.v -test.run=^TestLocalSweep$",
    )
    print(output)
    line = next(line for line in output.splitlines() if ": burst " in line)
    success, events, replayed = map(int, line.split()[-3:])
    postgres()
    role("storage")
    time.sleep(3)
    role("subscriber")
    time.sleep(2)
    print(r.sql("show fsync;show synchronous_commit"))
    for _ in range(60):
        received = int(r.sql("select coalesce(max(received),0) from progress"))
        if received >= success:
            break
        time.sleep(0.25)
    result = r.sql(
        "select count(*),sum(quantity),(select sum(items) from totals) from receipts"
    )
    print(
        "receipts,units,totals",
        result,
        "original events",
        events,
        "gap",
        received - events,
    )
    assert received == success == events + replayed
    assert list(map(int, result.split("|"))) == [success] * 3


if __name__ == "__main__":
    space()
    try:
        r.setup(3)
        if sys.argv[1] == "app":
            app()
        elif sys.argv[1] == "fault":
            fault()
        elif sys.argv[1] == "burst":
            burst()
        elif sys.argv[1] in ("test", "sweep"):
            sweep = sys.argv[1] == "sweep"
            subprocess.run(
                [
                    "docker",
                    "run",
                    "--pull=never",
                    "--rm",
                    "--network",
                    r.net,
                    "--cpus",
                    "3",
                    "-e",
                    "LOCAL_SWEEP=" + ("1" if sweep else ""),
                    "-v",
                    f"{r.local}/check:/check:ro",
                    r.image,
                    "sh",
                    "-ec",
                    f"echo {r.cluster} >/tmp/fdb.cluster; exec /check -test.v"
                    + (
                        " -test.run=^TestLocalSweep$"
                        if sweep
                        else " -test.bench=BenchmarkPhases -test.benchmem"
                    ),
                ],
                check=True,
            )
            space()
        else:
            raise ValueError(sys.argv[1])
    except BaseException:
        for name in r.names:
            subprocess.run(["docker", "logs", "--tail", "6", name], check=False)
        raise
    finally:
        r.cleanup()
