"""Estimate the cost of one run before any instances are requested."""

import math


def minutes(workload):
    duration = workload["DURATION"]
    seconds = int(duration[:-1]) * (60 if duration.endswith("m") else 1)
    # Each VU level in cart.js allows five seconds for outstanding requests.
    return math.ceil((seconds + 5) * len(workload["VUS"].split(",")) / 60)


def disk_and_ip(size, iops, throughput, rates):
    # gp3 includes 3000 IOPS and 125 MiB/s. AWS quotes throughput in GiB/s-month.
    monthly = (
        size * rates["EBS:VolumeUsage.gp3"]
        + max(0, iops - 3000) * rates["EBS:VolumeP-IOPS.gp3"]
        + max(0, throughput - 125) / 1024 * rates["EBS:VolumeP-Throughput.gp3"]
    )
    return monthly / 730 + rates["PublicIPv4:InUseAddress"]


def print_estimate(cfg, nodes, compute):
    # Illustrative USD rates only. Medium on SkyPilot 0.14.3 is gp3,
    # 3500 IOPS and 218 MiB/s. No live regional pricing is available here.
    rates = {
        "EBS:VolumeUsage.gp3": 0.0928,
        "EBS:VolumeP-IOPS.gp3": 0.0058,
        "EBS:VolumeP-Throughput.gp3": 47.5136,
        "PublicIPv4:InUseAddress": 0.005,
    }
    extra = nodes * disk_and_ip(cfg["resources"]["disk_size"], 3500, 218, rates)
    hourly = compute + extra
    scope = f"rounded Spot compute ${compute:.2f}/h + assumed gp3 and IPv4 ${extra:.4f}/h"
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
    return {
        "spot_usd_per_hour": compute,
        "assumed_disk_and_ip_usd_per_hour": extra,
        "low_usd": hourly * low / 60,
        "high_usd": hourly * high / 60,
    }
