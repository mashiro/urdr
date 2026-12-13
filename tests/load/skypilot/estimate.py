"""Estimate the cost of one run before any instances are requested."""

import json
import math
import re

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from sky.clouds.aws import AWS
from sky.utils.resources_utils import DiskTier


def minutes(workload):
    duration = workload["DURATION"]
    seconds = int(duration[:-1]) * (60 if duration.endswith("m") else 1)
    # Each VU level in cart.js allows five seconds for outstanding requests.
    return math.ceil((seconds + 5) * len(workload["VUS"].split(",")) / 60)


def regional_rates(region):
    client = boto3.client(
        "pricing",
        region_name="us-east-1",
        config=Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 1}),
    )
    rates = {}
    for service, field, value in (
        ("AmazonEC2", "volumeApiName", "gp3"),
        ("AmazonVPC", "group", "VPCPublicIPv4Address"),
    ):
        pages = client.get_paginator("get_products").paginate(
            ServiceCode=service,
            Filters=[
                {"Type": "TERM_MATCH", "Field": "regionCode", "Value": region},
                {"Type": "TERM_MATCH", "Field": field, "Value": value},
            ],
        )
        for page in pages:
            for raw in page["PriceList"]:
                item = json.loads(raw)
                usage = item["product"]["attributes"]["usagetype"]
                key = re.sub(r"^[A-Z0-9]+-", "", usage)
                for term in item["terms"]["OnDemand"].values():
                    for rate in term["priceDimensions"].values():
                        rates[key] = float(rate["pricePerUnit"]["USD"])
    return rates


def disk_and_ip(size, iops, throughput, rates):
    # gp3 includes 3000 IOPS and 125 MiB/s. AWS quotes throughput in GiB/s-month.
    monthly = (
        size * rates["EBS:VolumeUsage.gp3"]
        + max(0, iops - 3000) * rates["EBS:VolumeP-IOPS.gp3"]
        + max(0, throughput - 125) / 1024 * rates["EBS:VolumeP-Throughput.gp3"]
    )
    return monthly / 730 + rates["PublicIPv4:InUseAddress"]


def print_estimate(cfg, region, nodes, compute):
    resources = cfg["resources"]
    hourly = compute
    scope = "Spot compute only"
    try:
        specs = AWS._get_disk_specs(DiskTier(resources["disk_tier"]))
        if specs["disk_tier"] != "gp3":
            raise ValueError("only gp3 is priced")
        extra = nodes * disk_and_ip(
            resources["disk_size"],
            specs["disk_iops"],
            specs["disk_throughput"],
            regional_rates(region),
        )
        hourly += extra
        scope = "Spot + gp3 + one public IPv4 per node"
    except (ClientError, BotoCoreError, KeyError, ValueError) as exc:
        print(f"Disk and IPv4 rates unavailable ({type(exc).__name__}).")
    duration = minutes(cfg["workload"])
    low, high = duration + 8, duration + 18
    print(
        f"Estimated run: ${hourly * low / 60:.4f}–${hourly * high / 60:.4f} USD "
        f"({scope}, ${hourly:.4f}/h)."
    )
    print(
        f"Assumes all {nodes} nodes for {low}–{high} min including 8–18 min for setup and cleanup. "
        "Excludes tax and transfers. No hard spending cap.",
        flush=True,
    )
