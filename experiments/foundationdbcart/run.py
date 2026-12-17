import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
from pathlib import Path

image = "urdr-fdb748"
local = Path(".local").resolve()
net = "uf" + uuid.uuid4().hex[:8]
names = []
volumes = []


def cmd(*args, **kw):
    return subprocess.check_output(args, text=True, **kw).strip()


def docker(*args, **kw):
    return cmd("docker", *args, **kw)


def start(name, cpu, mem, *args, volume=None):
    flags = []
    if volume:
        vol = net + name
        volumes.append(vol)
        flags = ["-v", vol + ":" + volume]
    docker(
        "run",
        "-d",
        "--name",
        net + name,
        "--network",
        net,
        "--network-alias",
        name,
        "--cpus",
        str(cpu),
        "--memory",
        mem,
        *flags,
        *args,
    )
    names.append(net + name)


def db(i, *, init=False):
    start(
        "db" + str(i),
        2,
        "1g",
        *(["--init"] if init else []),
        "--ip",
        base + str(16 if i == 4 else i + 2),
        image,
        "sh",
        "-ec",
        f"echo {cluster} >/tmp/fdb.cluster; exec fdbserver -C /tmp/fdb.cluster -p {base}{16 if i == 4 else i + 2}:4500 -i {i:016x} -d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB",
        volume="/data",
    )


def cli(q):
    return docker(
        "exec",
        net + "db1",
        "fdbcli",
        "-C",
        "/tmp/fdb.cluster",
        "--timeout",
        "15",
        "--exec",
        q,
    )


def setup(n, *, init=False):
    global base, cluster
    docker("network", "create", net)
    subnet = docker(
        "network", "inspect", net, "--format", "{{(index .IPAM.Config 0).Subnet}}"
    )
    base = subnet.split("/")[0].rsplit(".", 1)[0] + "."
    cluster = "cart:trial@" + ",".join(
        base + str(i + 3) + ":4500" for i in range(min(n, 3))
    )
    for i in range(1, n + 1):
        db(i, init=init)
    time.sleep(2)
    print(
        cli("configure new " + ("single" if n == 1 else "double") + " ssd"), flush=True
    )
    print(cli("status"), flush=True)


def cleanup():
    if names:
        subprocess.run(
            ["docker", "rm", "-f", *names], stdout=subprocess.DEVNULL, check=False
        )
    if volumes:
        subprocess.run(
            ["docker", "volume", "rm", *volumes], stdout=subprocess.DEVNULL, check=False
        )
    docker("network", "rm", net)


def contract():
    # Stream the assertions even when the test binary exits nonzero.
    subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "--network",
            net,
            "-v",
            f"{local}:/bintrial:ro",
            image,
            "sh",
            "-ec",
            f"echo {cluster} >/tmp/fdb.cluster; exec /bintrial/check -test.v",
        ],
        check=True,
    )


def sql(q):
    return docker("exec", net + "pg", "psql", "-U", "postgres", "-Atc", q)


def endpoint(name):
    return "http://" + docker("port", net + name, "8080/tcp")


def metrics():
    return json.load(urllib.request.urlopen(storage + "/readyz", timeout=3))


def services():
    global app, storage
    if (local / "cart").stat().st_mtime < max(
        p.stat().st_mtime for p in Path("_trial").glob("*.go")
    ):
        subprocess.run(["bash", "build.sh"], check=True)
    start(
        "pg",
        1,
        "512m",
        "-e",
        "POSTGRES_PASSWORD=demo",
        "postgres:19.0",
        volume="/var/lib/postgresql",
    )
    for _ in range(60):
        if (
            subprocess.run(
                [
                    "docker",
                    "exec",
                    net + "pg",
                    "pg_isready",
                    "-h",
                    "127.0.0.1",
                    "-U",
                    "postgres",
                ],
                stdout=subprocess.DEVNULL,
                check=False,
            ).returncode
            == 0
        ):
            break
        time.sleep(0.5)
    print("fsync/synchronous_commit", sql("show fsync;show synchronous_commit"))
    for role in ["storage", "app"]:
        env = (
            ["-e", "DATABASE_URL=postgres://postgres:demo@pg/postgres?sslmode=disable"]
            if role == "app"
            else []
        )
        if os.getenv("TRACE") and role == "storage":
            env += [
                "-e",
                "OTEL_SDK_DISABLED=false",
                "-e",
                "OTEL_EXPORTER_OTLP_ENDPOINT=http://host.docker.internal:4318",
                "-e",
                "OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf",
                "-e",
                "OTEL_TRACES_SAMPLER=traceidratio",
                "-e",
                "OTEL_TRACES_SAMPLER_ARG=0.001",
                "-e",
                "OTEL_METRICS_EXPORTER=none",
                "-e",
                "OTEL_LOGS_EXPORTER=none",
            ]
        start(
            role,
            1,
            "384m",
            "-v",
            f"{local}/cart:/cart:ro",
            "-p",
            "127.0.0.1::8080",
            "-e",
            "GOMAXPROCS=1",
            "-e",
            "OTEL_SDK_DISABLED=true",
            *env,
            image,
            "sh",
            "-ec",
            f"echo {cluster} >/tmp/fdb.cluster; cp /cart /tmp/app; exec /tmp/app {role}",
        )
    app, storage = endpoint("app"), endpoint("storage")
    time.sleep(2)
    print(
        docker(
            "inspect",
            "--format",
            "{{.Name}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}",
            *names,
        )
    )
    print(metrics(), flush=True)


def sample(done):
    while not done.is_set():
        try:
            cpu = docker(
                "stats",
                "--no-stream",
                "--format",
                "{{.Name}}={{.CPUPerc}}/{{.MemUsage}}",
                *names,
            )
            m = metrics()
            m["backlog"] = m["events"] - int(
                sql("select coalesce(max(received),0) from progress")
            )
            print(
                "sample",
                round(time.time(), 2),
                json.dumps(m),
                cpu.replace("\n", " "),
                flush=True,
            )
        except (OSError, ValueError, subprocess.SubprocessError) as e:
            print(e)
        done.wait(3)


def load(vus, duration, mode="cart"):
    print("load", vus, duration, mode, time.time(), flush=True)
    done = threading.Event()
    t = threading.Thread(target=sample, args=(done,))
    t.start()
    try:
        k6 = subprocess.run(
            [
                "k6",
                "run",
                "-q",
                "-e",
                "BASE_URL=" + app,
                "-e",
                "MODE=" + mode,
                "-e",
                "ITEMS=10",
                "-e",
                "COMMAND_IDS=1",
                "-e",
                "VUS=" + vus,
                "-e",
                "DURATION=" + duration,
                "../../tests/load/cart.js",
            ],
            check=False,
        )
        print("k6 exit", k6.returncode, flush=True)
    finally:
        done.set()
        t.join()
    audit()


def audit():
    m = metrics()
    for _ in range(60):
        n = int(sql("select coalesce(max(received),0) from progress"))
        if m["events"] == n:
            break
        time.sleep(0.25)
    print(
        "audit",
        m,
        "progress",
        n,
        "count/adds/units/p95/p99/mismatched SKUs",
        flush=True,
    )
    result = sql("""select count(*),count(*) filter(where sku<>''),sum(quantity),
    percentile_cont(.95) within group(order by lag_ms),percentile_cont(.99) within group(order by lag_ms),
    (select count(*) from (select sku,sum(quantity) q from receipts where sku<>'' group by sku) r full join totals using(sku) where items is distinct from q) from receipts""")
    print(result, flush=True)
    rows, adds, units, _, _, mismatch = result.split("|")
    assert n == m["events"] == int(rows) and adds == units and mismatch == "0"


if __name__ == "__main__":
    try:
        setup(int(sys.argv[1]))
        if sys.argv[2] == "test":
            contract()
        else:
            services()
            load("32", "10s")
            load("32,128", sys.argv[2])
            print(cli("status details"))
    except:
        for name in names:
            subprocess.run(["docker", "logs", "--tail", "12", name], check=False)
        raise
    finally:
        cleanup()
