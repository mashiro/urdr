"""Plan by default. Only --launch provisions AWS resources."""

import argparse
import json
import math
import os
import re
import secrets
import signal
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from functools import cache
from pathlib import Path

import boto3
import load_iam
import sky
import yaml
from capture import collect
from estimate import print_estimate
from sky.catalog import aws_catalog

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
    if cfg["resources"].get("use_spot") is not True or cfg["resources"][
        "autostop"
    ] != dict(idle_minutes=60, wait_for="none", down=True):
        raise ValueError("Spot and 60-minute autodown must be enabled")
    load = cfg["workload"]
    levels = [int(v) for v in load["VUS"].split(",")]
    if (
        min(levels) < 1
        or len(set(levels)) != len(levels)
        or load["MODE"] not in ("cart", "aggregate", "await")
    ):
        raise ValueError("Invalid VUS or MODE")
    if not re.fullmatch("[1-9][0-9]*[sm]", load["DURATION"]):
        raise ValueError("Invalid duration")


def prices(kind):
    zones = {}
    for region in aws_catalog.get_region_zones_for_instance_type(kind, True):
        for zone in region.zones:
            cost = aws_catalog.get_hourly_cost(kind, True, region.name, zone.name)
            if math.isfinite(cost) and cost > 0:
                zones[region.name, zone.name] = cost
    return zones


def cheapest(rates, counts):
    common = set.intersection(*(set(p) for p in rates.values()))
    if not common:
        raise ValueError("No common spot zone for the selected roles")
    return min(
        (sum(rates[r][zone] * counts[r] for r in counts), zone) for zone in common
    )


@cache
def ubuntu_image(region):
    """Resolve one Canonical Ubuntu Server 24.04 LTS AMI per region per run."""
    ssm = boto3.client("ssm", region_name=region)
    image = ssm.get_parameter(
        Name="/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
    )["Parameter"]["Value"]
    if not re.fullmatch(r"ami-[0-9a-f]{17}", image):
        raise ValueError(f"Invalid Ubuntu AMI for {region}")
    return image


def task_for(cfg, role, region, zone, ips, password):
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
    command = "python3 node.py"
    if role != "app":
        command = """set -euo pipefail
curl -fsSL https://mise.run | sh
export PATH="$HOME/.local/bin:$PATH"
mise trust mise.toml
mise install
mise exec -- python3 node.py"""
    return sky.Task.from_yaml_config(
        {
            "name": "urdr-" + role,
            "workdir": str((Path(os.environ.get("LOAD_BUNDLE", ".")) / role).resolve()),
            "num_nodes": cfg[role]["count"],
            "resources": dict(
                cfg["resources"],
                infra=f"aws/{region}/{zone}",
                instance_type=cfg[role]["type"],
                image_id=ubuntu_image(region),
            ),
            "envs": env,
            "secrets": {"PGPASSWORD": password} if role in ("db", "app") else {},
            "run": command,
        }
    )


def launch_config(region):
    """Scope remote identities to this request and check workspace precedence."""
    from sky import skypilot_config
    from sky.server.requests import payloads

    config = payloads.get_override_skypilot_config_from_client()
    identities = dict.fromkeys(
        ("gcp", "kubernetes", "ssh", "azure", "oci", "nebius", "vast", "slurm"),
        "NO_UPLOAD",
    )
    identities["aws"] = load_iam.NAME
    for cloud, identity in identities.items():
        config.setdefault(cloud, {})["remote_identity"] = identity
    with skypilot_config.override_skypilot_config(config):
        for cloud, identity in identities.items():
            effective = skypilot_config.get_effective_workspace_region_config(
                cloud=cloud, keys=("remote_identity",), region=region
            )
            if effective != identity:
                raise RuntimeError(f"Conflicting {cloud}.remote_identity for {region}")
    return config


class LocalSky:
    """Use the local SkyPilot 0.14.3 API with the optional price table disabled."""

    collect = staticmethod(collect)
    get = staticmethod(sky.get)
    down = staticmethod(sky.down)
    tail_logs = staticmethod(sky.tail_logs)

    @staticmethod
    def payload(task, cluster_name):
        from sky.server.requests import payloads
        from sky.utils import dag_utils

        dag = dag_utils.convert_entrypoint_to_dag(task)
        body = payloads.LaunchBody(
            override_skypilot_config=launch_config(next(iter(task.resources)).region),
            task=dag_utils.dump_dag_to_yaml_str(dag),
            cluster_name=cluster_name,
            quiet_optimizer=True,
        )
        return json.loads(body.model_dump_json())

    @staticmethod
    def launch(task, cluster_name):
        from sky.server import common

        if not common.is_api_server_local():
            raise RuntimeError("This launcher requires the local SkyPilot API server")
        from sky.client import sdk
        from sky.utils import dag_utils

        sdk.validate(dag_utils.convert_entrypoint_to_dag(task))
        response = common.make_authenticated_request(
            "POST", "/launch", json=LocalSky.payload(task, cluster_name), timeout=5
        )
        return common.get_request_id(response)


def run(cfg, region, zone, api):
    prefix = "urdr-" + uuid.uuid4().hex[:10]
    password = secrets.token_hex(32)
    ips = {}
    handles = {}
    names = []
    pending = {}
    try:
        for role in roles(cfg):
            task = task_for(cfg, role, region, zone, ips, password)
            name = prefix + "-" + role
            names.append(name)
            print("Provisioning", name, flush=True)
            job, handle = api.get(api.launch(task, cluster_name=name))
            handles[role] = handle
            ips[role] = handle.cached_internal_ips
            if job is None or not ips[role] or len(set(ips[role])) != task.num_nodes:
                raise RuntimeError(f"{role}: missing job or private IPs")
            print(name, ips[role], flush=True)
        try:
            if api.tail_logs(name, job, follow=True) != 0:
                raise RuntimeError("k6 job failed")
        finally:
            api.collect(handles)
    finally:
        failed = []
        for name in reversed(names):
            try:
                pending[name] = api.down(name)
            except Exception as exc:
                print(exc, file=sys.stderr)
                failed.append(name)
        for name, request in pending.items():
            try:
                api.get(request)
            except Exception as exc:
                print(exc, file=sys.stderr)
                failed.append(name)
        if failed:
            raise RuntimeError("Verify cleanup: sky down -y " + " ".join(failed))


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--launch", action="store_true")
    args = parser.parse_args()
    validate(CONFIG)
    rates = {r: prices(CONFIG[r]["type"]) for r in roles(CONFIG)}
    counts = {r: CONFIG[r]["count"] for r in roles(CONFIG)}
    price, (region, zone) = cheapest(rates, counts)
    print(
        datetime.now(timezone.utc).isoformat(),
        subprocess.check_output(
            ["git", "describe", "--always", "--dirty"], text=True
        ).strip(),
    )
    print(region, "Ubuntu Server 24.04 LTS", ubuntu_image(region))
    for r in roles(CONFIG):
        task_for(
            CONFIG,
            r,
            region,
            zone,
            {"db": ["10.0.0.1"], "app": ["10.0.0.2"], "otelop": ["10.0.0.3"]},
            "placeholder",
        )
        print(
            r, counts[r], "x", CONFIG[r]["type"], rates[r][region, zone], "USD/h each"
        )
    print(
        zone,
        sum(counts.values()),
        "nodes, catalog spot compute only:",
        round(price, 5),
        "USD/h",
    )
    print(CONFIG["workload"], "per generator", flush=True)
    print_estimate(CONFIG, region, sum(counts.values()), price)
    if args.launch:
        if not os.environ.get("LOAD_BUNDLE") or not os.environ.get("LOAD_RESULTS"):
            parser.error("Launch with the load-spot mise task")
        load_iam.preflight()
        signal.signal(signal.SIGTERM, signal.default_int_handler)
        run(CONFIG, region, zone, LocalSky)
    else:
        print("Plan only. No resources requested.")


if __name__ == "__main__":
    main()
