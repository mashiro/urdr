"""Plan by default. Only --launch provisions AWS resources."""

import argparse
import ipaddress
import json
import os
import re
import secrets
import signal
import subprocess
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import yaml

from capture import restore
from check_results import check
from estimate import print_estimate


CONFIG = yaml.safe_load(Path("load.yaml").read_text())
ROLES = ("otelop", "db", "app", "k6")


def roles(cfg):
    return [r for r in ROLES if r != "otelop" or cfg["otelop"]["enabled"]]


def validate(cfg):
    for role in ROLES:
        count = cfg[role]["count"]
        if type(count) is not int or count < 1:
            raise ValueError(f"{role}: expected a positive node count")
        if not re.fullmatch(
            r"[cm][5-9](?:a|i|i-flex)?\.(?:large|[0-9]*xlarge)", cfg[role]["type"]
        ):
            raise ValueError("Use an x86 C or M instance, e.g. c7i.xlarge")
    telemetry = cfg["otelop"]
    ratio = telemetry["sample_ratio"]
    if (
        type(telemetry["enabled"]) is not bool
        or telemetry["count"] != 1
        or type(ratio) not in (int, float)
        or not 0 < ratio <= 1
    ):
        raise ValueError("Expected one otelop node and a trace ratio in (0, 1]")
    resources = cfg["resources"]
    if (
        set(resources) != {"disk_size", "disk_tier", "autostop", "use_spot"}
        or resources["disk_tier"] != "medium"
        or type(resources["disk_size"]) is not int
        or resources["disk_size"] < 1
        or resources["use_spot"] is not True
        or resources["autostop"] != dict(idle_minutes=60, wait_for="none", down=True)
        or resources["autostop"]["down"] is not True
    ):
        raise ValueError("Spot and 60-minute autodown must be enabled")
    load = cfg["workload"]
    if (
        set(load) != {"VUS", "DURATION", "MODE", "COMMAND_IDS"}
        or load["COMMAND_IDS"] not in ("0", "1")
    ):
        raise ValueError("Unexpected workload environment")
    levels = [int(v) for v in load["VUS"].split(",")]
    if (
        min(levels) < 1
        or len(set(levels)) != len(levels)
        or load["MODE"] not in ("cart", "aggregate", "await")
    ):
        raise ValueError("Invalid VUS or MODE")
    if not re.fullmatch("[1-9][0-9]*[sm]", load["DURATION"]):
        raise ValueError("Invalid duration")


def task_for(cfg, role, infra, ips):
    n = cfg["app"]["count"]
    pool = max(8, min(64, 256 // (3 * n)))
    env = {"LOAD_ROLE": role}
    if cfg["otelop"]["enabled"]:
        env["HOST_OTLP"] = "self" if role == "otelop" else f"{ips['otelop'][0]}:4317"
    if role == "db":
        env["MAX_CONNECTIONS"] = str(max(300, 32 + n * (3 * pool + 4)))
    elif role == "app":
        env.update(DB_IPS=" ".join(ips["db"]), POOL_SIZE=str(pool))
        env["OTEL_SDK_DISABLED"] = "true"
        if cfg["otelop"]["enabled"]:
            env.update(
                OTEL_SDK_DISABLED="false",
                OTEL_EXPORTER_OTLP_ENDPOINT=f"http://{env['HOST_OTLP']}",
                OTEL_EXPORTER_OTLP_PROTOCOL="grpc",
                OTEL_TRACES_SAMPLER="parentbased_traceidratio",
                OTEL_TRACES_SAMPLER_ARG=str(cfg["otelop"]["sample_ratio"]),
                OTEL_METRIC_EXPORT_INTERVAL="5000",
                OTEL_LOGS_EXPORTER="none",
            )
    elif role == "k6":
        env.update(cfg["workload"], APP_IPS=" ".join(ips["app"]))
    setup = "set -euo pipefail\n"
    if cfg["otelop"]["enabled"]:
        setup += 'env -i HOME="$HOME" PATH="$PATH" bash collector.sh\n'
    command = "python3 node.py"
    if role != "app":
        setup += """curl -fsSL https://mise.run | sh
export PATH="$HOME/.local/bin:$PATH"
mise trust mise.toml
mise install
if [[ $LOAD_ROLE == otelop ]]; then
    mise exec -- otelop --version
    python3 -c 'from cryptography.hazmat.primitives.ciphers.aead import AESGCM'
fi"""
        command = '"$HOME/.local/bin/mise" exec -- python3 node.py'
    return {
        "name": "urdr-" + role,
        "workdir": str((Path(os.environ["LOAD_BUNDLE"]) / role).resolve()),
        "num_nodes": cfg[role]["count"],
        "resources": dict(
            cfg["resources"], infra=infra, instance_type=cfg[role]["type"]
        ),
        "envs": env,
        "setup": setup,
        "run": command,
    }


ENDPOINT = "http://127.0.0.1:46580"


def sky(*args, secret=None, timeout=180, output=None):
    env = dict(
        os.environ,
        SKYPILOT_API_SERVER_ENDPOINT=ENDPOINT,
        SKYPILOT_PROJECT_CONFIG=str(Path(".sky.yaml").resolve()),
    )
    for name in ("PGPASSWORD", "SNAPSHOT_KEY"):
        env.pop(name, None)
    if secret:
        env.update(secret)
    # Never echo raw launch errors, task environment or snapshot frames.
    proc = subprocess.run(
        ["sky", *args], env=env, timeout=timeout, check=True,
        stdin=subprocess.DEVNULL, stdout=output or subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if output is None:
        return re.sub(r"\x1b\[[0-9;]*m", "", proc.stdout.decode())


def check_identities():
    identity = yaml.safe_load(Path(".sky.yaml").read_text())
    expected = {
        k: {"remote_identity": "NO_UPLOAD"}
        for k in ("azure", "gcp", "kubernetes", "nebius", "oci", "slurm", "ssh", "vast")
    }
    expected["aws"] = {"remote_identity": "urdr-load-autodown"}
    if identity != expected or "SKYPILOT_CONFIG" in os.environ:
        raise RuntimeError("Unexpected SkyPilot identity configuration")


def server():
    info = json.loads(sky("api", "info", "-o", "json"))
    if (
        info["server"]["url"] != ENDPOINT
        or info["server"]["status"] != "healthy"
        or info["server"]["version"] != "0.14.3"
        or info["client"]["version"] != "0.14.3"
    ):
        raise RuntimeError("Expected local SkyPilot 0.14.3")


def launch_yaml(task, *flags, secret=None, timeout=180):
    with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
        yaml.safe_dump(task, f)
        f.flush()
        return sky("launch", "-y", *flags, f.name, secret=secret, timeout=timeout)


def quote(cfg, kind, infra):
    task = {"resources": dict(cfg["resources"], infra=infra, instance_type=kind)}
    table = launch_yaml(task, "--dryrun")
    rows = re.findall(
        r"AWS\s+\(([a-z]+(?:-[a-z]+)+-\d+[a-z])\)\s+" + re.escape(kind)
        + r"\[Spot\]\s+\S+\s+\S+\s+\S+\s+(\d+\.\d+)\s+✔", table, re.I,
    )
    if len(rows) != 1 or float(rows[0][1]) <= 0:
        raise RuntimeError(f"No unambiguous SkyPilot Spot quote for {kind}")
    zone, price = rows[0]
    return f"aws/{zone[:-1]}/{zone}", float(price)


def estimate(cfg):
    # SkyPilot prints only the best zone per instance type. Use the most
    # numerous type as the anchor, then quote all others in that zone.
    counts = {}
    for role in roles(cfg):
        kind = cfg[role]["type"]
        counts[kind] = counts.get(kind, 0) + cfg[role]["count"]
    anchor = max(counts, key=counts.get)
    infra, price = quote(cfg, anchor, "aws")
    total = 0
    for kind, count in counts.items():
        if kind != anchor:
            other, price = quote(cfg, kind, infra)
            if other != infra:
                raise RuntimeError("No common Spot zone")
        print(infra, count, "x", kind, price, "USD/h each")
        total += price * count
    print(cfg["workload"], "per generator")
    return infra, print_estimate(cfg, sum(counts.values()), total)


def check_cluster(name, task, workspace):
    records = json.loads(sky("status", "-o", "json", name))
    if len(records) != 1:
        raise RuntimeError(f"{name}: missing or ambiguous SkyPilot status")
    record = records[0]
    count = task["num_nodes"]
    resources = task["resources"]
    description = record["resources_str_full"]
    if (
        record["name"] != name
        or record["status"] != "UP"
        or record["workspace"] != workspace
        or record["cloud"].lower() != "aws"
        or record["region"] != resources["infra"].split("/")[1]
        or record["nodes"] != count
        or record["autostop"] != 60
        or record["to_down"] is not True
        or not description.startswith(f"{count}x[spot](")
        or resources["instance_type"] not in description
    ):
        raise RuntimeError(f"{name}: unexpected placement, Spot status or autodown")


def private_ips(name, count):
    command = """cd "$HOME" &&
        timeout 360 bash -c 'until test -s urdr-results/ips.txt; do sleep 1; done' &&
        cat urdr-results/ips.txt"""
    text = sky("exec", name, command, timeout=420)
    rows = re.findall(r"URDR_IPS ([^\r\n]+)", text)
    hosts = rows[0].split() if len(rows) == 1 else []
    private = [
        ipaddress.ip_network(cidr)
        for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
    ]
    if (
        len(hosts) != count
        or len(set(hosts)) != count
        or any(not any(ipaddress.IPv4Address(h) in net for net in private)
               for h in hosts)
    ):
        raise RuntimeError(f"{name}: missing or invalid private IPs")
    return hosts


def wait_for_job(name, job, timeout, *, allow_failed=False):
    deadline = time.monotonic() + timeout
    while True:
        # SkyPilot 0.14.3 can print a progress line before the JSON object.
        text = sky("queue", "-o", "json", name, timeout=60)
        start = re.search(r"^\{", text, re.M)
        if not start:
            raise RuntimeError(f"{name}: missing job queue")
        data = json.loads(text[start.start():])
        matches = [row["status"] for row in data[name] if row["job_id"] == int(job)]
        if matches == ["SUCCEEDED"] or (allow_failed and matches == ["FAILED"]):
            return matches[0]
        if len(matches) != 1 or matches[0] not in ("INIT", "PENDING", "SETTING_UP", "RUNNING"):
            raise RuntimeError(f"{name}: unexpected job {job} status {matches}")
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{name}: job {job} did not finish")
        time.sleep(2)


def generators(name, job, count, root):
    status = wait_for_job(name, job, 3600, allow_failed=True)
    # A failed threshold still produces a report. Let other ranks return
    # theirs even when one generator exited without writing a file.
    command = """if cd "$HOME/urdr-results" && [[ -f done || -f failed ]] && [[ -s summary.json ]]; then
        printf 'URDR_K6 %s\\n' "$(cat summary.json)"
    fi"""
    text = sky("exec", name, "--num-nodes", str(count), command)
    results = [
        json.loads(line.partition("URDR_K6 ")[2])
        for line in text.splitlines() if "URDR_K6 {" in line
    ]
    for item in results:
        rank = item["generator"]
        if type(rank) is not int or not 0 <= rank < count:
            raise ValueError("Invalid generator rank")
        dest = root / f"k6-{rank}"
        dest.mkdir()
        (dest / "summary.json").write_text(json.dumps(item) + "\n")
        print(item["summary"], flush=True)
    if status == "FAILED":
        raise RuntimeError(f"{name}: job {job} FAILED, saved {len(results)}/{count} reports")
    check(results, count)


def collect(cfg, jobs, root):
    errors = []
    for role in ("app", "db", "otelop"):
        if role not in jobs:
            continue
        name, job = jobs[role]
        try:
            sky(
                "exec", name, "--num-nodes", str(cfg[role]["count"]),
                'cd "$HOME/urdr-results" && touch stop',
            )
            wait_for_job(name, job, 120)
            if role == "otelop":
                key = secrets.token_hex(32)
                with tempfile.TemporaryFile() as stream:
                    sky(
                        "exec", name, "--secret", "SNAPSHOT_KEY",
                        "python3 capture.py snapshot",
                        secret={"SNAPSHOT_KEY": key}, output=stream, timeout=600,
                    )
                    stream.seek(0)
                    restore(stream, bytes.fromhex(key), root / "otelop-0")
        except Exception as exc:
            errors.append(f"{name}: {type(exc).__name__}")
    if errors:
        raise RuntimeError("Incomplete capture: " + ", ".join(errors))


def cleanup(names):
    failed = []
    for name in reversed(names):
        try:
            result = sky("down", "-y", name, timeout=300)
            # 0.14.3 can exit zero after reporting a per-cluster failure.
            if (
                f"Terminating cluster {name}...done." not in result
                or json.loads(sky("status", "--refresh", "-o", "json", name)) != []
            ):
                failed.append(name)
        except (Exception, KeyboardInterrupt):
            failed.append(name)
    if failed:
        raise RuntimeError("Verify cleanup: sky down -y " + " ".join(failed))


def run(cfg, infra, workspace, root, cost):
    prefix = "urdr-" + uuid.uuid4().hex[:10]
    clusters = {role: f"{prefix}-{role}" for role in roles(cfg)}
    record = dict(infra=infra, workspace=workspace, clusters=list(clusters.values()), estimate=cost)
    (root / "run.json").write_text(json.dumps(record, indent=2) + "\n")
    password = secrets.token_hex(32)
    ips = {}
    names = []
    jobs = {}
    try:
        for role, name in clusters.items():
            task = task_for(cfg, role, infra, ips)
            if json.loads(sky("status", "-o", "json", name)) != []:
                raise RuntimeError(f"Refusing to reuse {name}")
            names.append(name)
            print("Provisioning", name, flush=True)
            flags = ["-d", "-c", name, "--workspace", workspace]
            secret = None
            if role in ("db", "app"):
                flags.extend(["--secret", "PGPASSWORD"])
                secret = {"PGPASSWORD": password}
            text = launch_yaml(task, *flags, secret=secret, timeout=1800)
            ids = re.findall(r"^Job ID: (\d+)\s*$", text, re.M)
            if len(ids) != 1:
                raise RuntimeError(f"{name}: missing or ambiguous job ID")
            job = ids[0]
            check_cluster(name, task, workspace)
            jobs[role] = name, job
            if role == "k6":
                generators(name, job, task["num_nodes"], root)
            else:
                ips[role] = private_ips(name, task["num_nodes"])
                print(name, ips[role], flush=True)
    finally:
        try:
            collect(cfg, jobs, root)
        finally:
            cleanup(names)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--launch", action="store_true")
    parser.add_argument("--validate", action="store_true")
    args = parser.parse_args()
    validate(CONFIG)
    if args.validate:
        print("Validated load.yaml locally.")
        return
    check_identities()
    if args.launch:
        if not os.environ.get("LOAD_BUNDLE") or not os.environ.get("LOAD_RESULTS"):
            parser.error("Launch with the load-spot mise task")
    server()
    print(datetime.now(timezone.utc).isoformat())
    infra, cost = estimate(CONFIG)
    if not args.launch:
        print("Plan only. No resources requested.")
        return
    workspace = json.loads(sky("workspace", "info", "-o", "json"))["workspace"]
    if not workspace:
        raise RuntimeError("SkyPilot could not resolve a writable workspace")
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    run(CONFIG, infra, workspace, Path(os.environ["LOAD_RESULTS"]), cost)


if __name__ == "__main__":
    main()
