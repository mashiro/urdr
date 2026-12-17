"""Generate dense role scripts or validate saved evidence. Never launches a role."""
import argparse
import ipaddress
import json
from pathlib import Path
import re
import shlex


ARMS = {"base": (3, 1, 1), "apps": (3, 2, 1), "gateways": (3, 1, 2),
        "six": (6, 1, 1), "nine": (9, 1, 1)}
NETWORKS = [ipaddress.ip_network(x) for x in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]


def inventory(values):
    hosts = [ipaddress.IPv4Address(ip) for ip in values]
    if len(hosts) != 17 or len(set(hosts)) != 17 or any(
            not any(ip in net for net in NETWORKS) for ip in hosts):
        raise ValueError("expected 17 distinct private addresses")
    return list(map(str, hosts))


def plan(hosts, arm, trial, rate=None, loss_target=None):
    if not re.fullmatch("[a-zA-Z0-9]{1,24}", trial):
        raise ValueError("invalid trial ID")
    count, writers, gateways = ARMS[arm]
    db = [f"{ip}:4500" for ip in hosts[:count]]
    p = dict(arm=arm, trial=trial, db=db, cluster="dense:"+trial+"@"+",".join(db[:3]),
                writers=[f"{ip}:8080" for ip in hosts[9:9+writers]],
                gateways=[f"{ip}:8401" for ip in hosts[11:11+gateways]],
                url="http://"+hosts[13]+":8500", subscriber=hosts[14]+":8600",
                sql=hosts[15], driver=hosts[16])
    if rate is not None:
        if type(rate) is not int or not 1 <= rate <= 8192:
            raise ValueError("one rate of 1..8192/s required")
        p["rate"] = rate
    if loss_target is not None:
        targets = {f"{name}{i+1}" for name, n in (("db", count), ("writer", writers),
                                                 ("gateway", gateways)) for i in range(n)}
        if not rate or loss_target not in targets:
            raise ValueError("select a participating loss target and sustained rate")
        p["loss_target"] = loss_target
    return p


def scripts(p):
    files = {}
    cluster = "/tmp/fdb.cluster"
    cli = f"fdbcli -C {cluster} --timeout 30 --exec "
    files["configure"] = cli + "'configure new double ssd'"
    files["status"] = cli + "'status json'"
    for i, addr in enumerate(p["db"], 1):
        files[f"db{i}"] = (f"fdbserver -C {cluster} -p {addr} -i {i:016x} "
                           f"-d /data/dense-{p['trial']} -L /tmp -m 4GiB -M 512MB --cache-memory 1GiB")
    for i, addr in enumerate(p["gateways"], 1):
        files[f"gateway{i}"] = f"./gateway -domain shop -source shop-1 -listen {addr}"

    def role(name, mode, addr="", peers=(), sql=False):
        env = dict(ROLE=mode, SYSTEM_URL=p["url"], ADDR=addr,
                   SYSTEM_PEERS=",".join("http://"+x for x in peers))
        if mode == "sustain":
            env.update(SYSTEM_RATE=str(p["rate"]), SYSTEM_TRIAL=p["trial"],
                       SYSTEM_TARGET=p.get("loss_target", ""), SYSTEM_ARM=p["arm"])
        if sql:
            env.update(PGHOST=p["sql"], PGPORT="5432", PGDATABASE="dense", PGUSER="dense",
                       SYSTEM_SQL="postgres")
        case = "TestSystemRole" if mode in ("subscriber", "writer") else "TestSystemHosts"
        timeout = "120s" if mode in ("driver", "schema", "owners") else "0"
        if mode == "sustain":
            timeout = "45m"
        files[name] = shlex.join(["env", *(k+"="+v for k, v in env.items()),
                                  "./systemtest", "-test.run=^"+case+"$", "-test.v", "-test.timeout="+timeout])

    role("proxy", "proxy", p["url"].removeprefix("http://"), p["gateways"])
    role("schema", "schema", sql=True)
    role("subscriber", "subscriber", p["subscriber"], sql=True)
    for i, addr in enumerate(p["writers"], 1):
        role(f"writer{i}", "writer", addr)
    role("driver", "sustain" if "rate" in p else "driver", peers=p["writers"], sql=True)
    role("owners", "owners")
    preamble = "#!/bin/bash\nset -euo pipefail\n"
    result = {}
    for name, command in files.items():
        check = ""
        if name.startswith(("db", "gateway")) or name in ("configure", "driver", "owners", "status"):
            check = f'test "$(cat {cluster})" = {shlex.quote(p["cluster"])}\n'
        result[name] = preamble + check + "exec " + command + "\n"
    return result


def verify(p, c):
    cfg = c["configuration"]
    data = c["data"]
    if (cfg["redundancy_mode"] != "double" or cfg["storage_engine"] != "ssd-2"
            or cfg["log_engine"] != "ssd-2" or cfg["coordinators_count"] != 3
            or c["connection_string"] != p["cluster"]):
        raise ValueError("configuration drift")
    if (c["full_replication"] is not True or data["state"]["healthy"] is not True
            or any(data["moving_data"][k] != 0 for k in ("in_queue_bytes", "in_flight_bytes"))
            or any(c["fault_tolerance"]["max_zone_failures_without_losing_"+k] < 1
                   for k in ("data", "availability"))):
        raise ValueError("replication, health, movement or fault tolerance")
    processes = {proc["address"]: proc for proc in c["processes"].values()}
    if set(processes) != set(p["db"]) or len(c["processes"]) != len(processes):
        raise ValueError("unexpected process set")
    roles = {}
    for i, addr in enumerate(p["db"], 1):
        proc = processes[addr]
        if any(proc["locality"][key] != f"{i:016x}" for key in ("machineid", "zoneid")):
            raise ValueError("machine or zone mismatch")
        roles[addr] = [r["role"] for r in proc["roles"]]
        if (("coordinator" in roles[addr]) != (i <= 3) or
                not any(r["role"] == "storage" and r["stored_bytes"] > 0 for r in proc["roles"])):
            raise ValueError("coordinator or storage mismatch")
    if sum("log" in rs for rs in roles.values()) < 2:
        raise ValueError("missing log hosts")
    return roles


def movement(old, new, before, after):
    added = set(new["db"])-set(old["db"])
    if old["cluster"] != new["cluster"] or not added or not set(old["db"]) < set(new["db"]):
        raise ValueError("expected expansion of same cluster")
    if set(before) != {f"cart{i:06d}" for i in range(48)} or before.keys() != after.keys():
        raise ValueError("sample set changed")
    seen = set()
    changed = 0
    for key, (digest, owners) in before.items():
        current, peers = after[key]
        for pair, p in ((owners, old), (peers, new)):
            if len(pair) != 2 or len(set(pair)) != 2 or not set(pair) <= set(p["db"]):
                raise ValueError("invalid owner pair")
        if digest != current or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("history changed")
        seen.update(peers)
        changed += set(owners) != set(peers)
    if not added <= seen:
        raise ValueError("no sampled history on some new machines")
    return changed


def evidence(path):
    lines = [s[7:] for s in path.read_text().splitlines() if s.startswith("OWNERS ")]
    if len(lines) != 1:
        raise ValueError("expected one placement snapshot")
    return json.loads(lines[0])


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("inventory", type=Path)
    ap.add_argument("arm", choices=ARMS)
    ap.add_argument("trial")
    ap.add_argument("--sustain-rate", type=int)
    ap.add_argument("--loss-target")
    action = ap.add_mutually_exclusive_group(required=True)
    action.add_argument("--out", type=Path)
    action.add_argument("--status", type=Path)
    action.add_argument("--compare", nargs=3, metavar=("OLD_ARM", "BEFORE", "AFTER"))
    args = ap.parse_args()
    hosts = inventory(args.inventory.read_text().split())
    p = plan(hosts, args.arm, args.trial, args.sustain_rate, args.loss_target)
    if args.status:
        text = args.status.read_text()
        print(json.dumps(verify(p, json.loads(text[text.index("{"):])["cluster"]), indent=2))
    elif args.compare:
        prior, before, after = args.compare
        print("moved history keys", movement(plan(hosts, prior, args.trial), p,
                                              evidence(Path(before)), evidence(Path(after))))
    else:
        args.out.mkdir()
        (args.out/"plan.json").write_text(json.dumps(p, indent=2)+"\n")
        (args.out/"fdb.cluster").write_text(p["cluster"]+"\n")
        for name, text in scripts(p).items():
            (args.out/(name+".sh")).write_text(text)


if __name__ == "__main__":
    main()
