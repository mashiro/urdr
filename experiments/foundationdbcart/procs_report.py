"""Verify and tabulate the saved 2x2 experiment without running Docker."""

import json
import math
import re
import sys
from pathlib import Path

from app_budget import OPS, require
from app_windows import line
from arrivals import delivered
from gateway_arrivals import delta, fmt
from gateway_procs import FIRST, ORDER, audit_total

RPC = OPS[4:]


def check_pool(pooled, groups):
    count = sum(x[0] for x in groups)
    if pooled[0] != count or not math.isclose(pooled[1]*count, sum(n*m for n, m, *_ in groups)):
        raise ValueError("RPC totals disagree")


def verdict(cells):
    shared = cells["S2"]
    premium = cells["D1"] - shared
    return (shared <= .95*cells["S1"], cells["D2"] <= .95*cells["D1"],
            premium > 0 and cells["D2"]-shared < premium/2)


def window(block, condition, index, seconds):
    n = 200*seconds
    require(block.startswith(f"{index} 200 {seconds}\n"))
    load = json.loads(line(block, "arrival"))
    data = json.loads(line(block, "summary"))
    require(delivered(load, n) and load["target"] == n and load["rate"] == data["rate"] == 200)
    calls = data["calls"]
    creates = calls["CreateCart"][0]
    require([calls[op][0] for op in OPS] == [creates, n, n, n, n+creates, n+creates, 2*n])
    require(f"checks: {3*n+creates} passed, 0 failed" in block)
    require(sum(data["adds"]) == n and sum(data["events"]) == n+creates)
    groups = data["gateways"]
    require(list(groups) == (["storage"] if condition[0] == "S" else ["storage", "gw1"]))
    for op in RPC:
        check_pool(calls[op], [group[op] for group in groups.values()])
    adds = [n] if len(groups) == 1 else data["adds"]
    for group, event, count in zip(groups.values(), data["events"], adds, strict=True):
        require([group[op][0] for op in RPC] == [event, event, count*2])
    return data, load


def read_cost(calls):
    lookup, _, history = [calls[op] for op in RPC]
    return 2*(lookup[0]*lookup[1]/history[0]+history[1])


def table(label, data, load, final, cumulative):
    usage = data["usage"]
    groups = data["gateways"]
    calls = data["calls"]
    pressure = data["pressure"]
    print("load", f"|{label}|{fmt(data['adds'], 0)}|{calls['CreateCart'][0]}|"
          f"{4000000/load['elapsed']:.2f}|{load['drops']}|"
          f"{fmt([load['lag95'], load['lag99'], load['worst']])}|"
          f"{fmt(final, 0)}|{cumulative}|")
    for role, ops in [*groups.items(), ("all", calls)]:
        if role == "all" and len(groups) == 1:
            continue
        names = groups if role == "all" else [role]
        cpu = sum(usage[r][0] for r in names)
        throttled = sum(usage[r][2] for r in names)
        detail = "|".join(fmt(ops[op][1:], 3) for op in RPC)
        print("rpc", f"|{label}|{role}|{detail}|{read_cost(ops):.3f}|{cpu:.3f}|{throttled}|")
    psi = [pressure[key] for key in ("cpu_some", "io_full", "memory_full")]
    peaks = [usage[r][4] for r in groups]
    print("vm", f"|{label}|{fmt(psi)}|{data['available']}|{fmt(peaks, 0)}|"
          f"{sum(u[0] for u in usage.values()):.3f}|{max(u[1] for u in usage.values())}|")


def series(blocks, order, offset=0):
    previous = 0
    placements = set()
    cells = {}
    for index, (condition, block) in enumerate(zip(order, blocks, strict=True)):
        require(block.startswith(f"{index} {condition}\n") and "replay OK" in block)
        locations = re.findall(r"^placement (.*)$", block, re.M)
        require(len(locations) == 2)
        placements.update(locations)
        setup, warm, measured = block.split("\nstage ")
        first, _ = window(warm, condition, 2*index, 6)
        data, load = window(measured, condition, 2*index+1, 20)
        for role in data["gateways"]:
            slots, budget, period = map(int, line(setup, "config "+role).split())
            require(slots == int(condition[1]) and budget*len(data["gateways"]) == 2*period)
        events = [x+y for x, y in zip(first["events"], data["events"], strict=True)]
        final = json.loads(line(block, "final"))
        require(delta(events, final) == ([3] if len(events) == 1 else [2, 1]))
        previous = audit_total(previous, final, sum(events), block)
        table(str(offset+index+1)+condition, data, load, final, previous)
        cells[condition] = (read_cost(data["calls"]), load["lag99"], data["calls"]["CreateCart"][0])
        if len(cells) == 4:
            costs, lag, creates = zip(*cells.values())
            require(max(lag)-min(lag) <= 5 and max(creates)-min(creates) <= 40)
            c = dict(zip(cells, costs))
            print("effects", *(round(100*(c[b]/c[a]-1), 2) for a, b in
                               (("S1", "S2"), ("D1", "D2"), ("S1", "D1"), ("S2", "D2"), ("S2", "D1"))),
                  verdict(c))
            cells.clear()
    print("placements", len(placements))


def report(text, reverse=None):
    blocks = text.split("\ncondition ")[1:]
    if reverse is None:
        series(blocks, ORDER)
        return
    if len(blocks) > 4:
        require(len(blocks) == 6 and blocks[-1].startswith("5 D1"))
        failed = json.loads(line(blocks[-1].split("\nstage ")[-1], "arrival"))
        require(failed["drops"] > 0 and not delivered(failed, 4000))
        print("interrupted reverse excluded", failed)
    series(blocks[:4], FIRST)
    series(reverse.split("\ncondition ")[1:], FIRST[::-1], 4)


if __name__ == "__main__":
    report(*(Path(path).read_text() for path in sys.argv[1:]))
