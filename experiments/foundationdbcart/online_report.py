"""Validate and summarize the four retained local trials."""
import json
import re
import sys
from pathlib import Path

from online import settled


def evidence(samples, address):
    moving = False
    prior = None
    for row in samples:
        data = row["moving"]
        written = data.get("total_written_bytes")
        moving |= data.get("in_flight_bytes", 0) > 0 or (
            written is not None and prior is not None and written > prior)
        prior = written
        storage = row["storage"].get(address)
        if moving and storage and storage[0] and storage[1]:
            return True
    return False


def pressure(a, b):
    seconds = b["uptime"] - a["uptime"]
    return [round((b[k]-a[k])/seconds/10000, 3)
            for k in ("cpu_some", "io_full", "memory_full")]


def report(path):
    log = path.read_text()
    rows = [json.loads(line[7:]) for line in log.splitlines() if line.startswith("sample ")]
    before = [s for s in rows if s["time"] < 40]
    base = before[-1]
    end = rows[-1]
    assert len(rows) == 27 and len(base["roles"]) == 3
    assert len({s["connection"] for s in rows}) == 1
    assert all(s["full"] and s["tolerance"]["max_zone_failures_without_losing_data"] == 1
               for s in rows)
    print(path.stem, "min MiB", min(s["available"] for s in rows), min(s["free"] for s in rows))
    print("storage pre/end", base["storage"], end["storage"])
    print("roles end", end["roles"])
    if path.stem.startswith("join"):
        new, = end["roles"].keys() - base["roles"].keys()
        print("new", new, "movement evidence", evidence(rows[len(before)-1:], new))
    else:
        assert len(end["roles"]) == 3
    for i, row in enumerate(rows):
        if not i or any(rows[i-1][k] != row[k] for k in ("roles", "health", "moving", "partitions")):
            print(row["time"], row["health"], row["partitions"], row["moving"], row["roles"])
    print("stable tail", settled(rows))
    data = json.loads(re.search(r"^summary (.*)$", log, re.M)[1])
    lag = re.findall(r"^(?:lag )?[123]\|(\d+)\|\{([\d.]+),([\d.]+)\}$", log, re.M)
    assert len(lag) == 3
    assert "replay OK" in log
    drops = data["dropped_iterations"]["count"]
    valid = drops == 0 and data["start_lag_ms"]["p(99)"] <= 20
    starts = 0
    total = 0
    tails = []
    for i, (phase, seconds, left, right) in enumerate([
        ("pre", 40, rows[0], rows[13]), ("middle", 25, rows[13], rows[22]),
        ("late", 15, rows[22], rows[-1])
    ]):
        def metric(key, tag=""):
            return data[key+"{phase:"+phase+tag+"}"]

        n = metric("cycle_starts")["count"]
        assert n == metric("cycle_completions")["count"] and n <= seconds*150
        starts += n
        creates = metric("checks", ",check:CreateCart")["passes"]
        assert metric("checks", ",check:AddItem")["passes"] == n
        assert metric("checks")["passes"] == 3*n+creates
        assert metric("checks")["fails"] == metric("http_req_failed")["passes"] == 0
        total += creates+n
        http = metric("http_req_duration", ",op:AddItem")
        tails.append(http["p(99)"])
        print(phase, n, creates, *[round(x, 3) for x in (
            http["p(95)"], http["p(99)"], metric("start_lag_ms")["p(99)"],
            *map(float, lag[i][1:]))], pressure(left["psi"], right["psi"]),
            right["gateway"]["retries"], right["gateway"]["conflicts"])
    assert total == sum(int(x[0]) for x in lag)
    assert f"durable OK events={total+3}\n" in log
    gateway = int(re.search(r"^final \[(\d+)\]$", log, re.M)[1])
    assert gateway <= total+3
    print("gateway undercount", total+3-gateway)
    assert starts == data["start_lag_ms"]["count"] and 0 <= 12000-starts <= drops
    valid &= starts == 12000
    assert ("exit 0" if valid else "exit 99") in log
    print("arrival gate", valid, "drops", drops, "shortfall", 12000-starts)
    return tails[1]/tails[0] if valid else None


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Assertions required")
    root = Path(sys.argv[1])
    for pair in ("1", "2"):
        control = report(root/f"control{pair}.log")
        join = report(root/f"join{pair}.log")
        if control and join:
            print("middle/pre relative change %", (join/control-1)*100)
        else:
            print("unmatched pair", pair)
