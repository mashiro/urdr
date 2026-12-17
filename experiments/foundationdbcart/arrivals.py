"""One local fixed-rate round or offline analysis of a retained run."""

import json
import sys
import time
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace

import app_budget
import app_windows
import local_commit as trial
import optimistic
import read_run
import run as r
import windows_run


def plan(rate, cap):
    return [(400, 64, 10, "A")] + [(rate, cap, 20, arm) for arm in "ABBA"]


LOW = plan(400, 64)
HIGH = plan(600, 96)


def delivered(row, target):
    return (row["starts"] == row["completed"] == target and row["drops"] == 0
            and row["lag99"] <= 20)


def compare(a, b):
    if (not a["valid"] or not b["valid"] or abs(a["lag99"] - b["lag99"]) > 5
            or abs(a["create"] - b["create"]) > .01):
        return None
    ratios = [y / x for x, y in zip(a["tails"], b["tails"], strict=True)]
    return max(ratios[:2]) <= .95 and max(ratios[2:]) <= 1, ratios[3] > 1.05, ratios[5] > 1.05


def command(args, rate):
    cmd = read_run.command(args)
    index = cmd.index("grafana/k6:2.4.0")
    script = Path("arrivals.js").resolve()
    return [*cmd[:index], "-v", f"{script}:/arrivals.js:ro", *cmd[index:-1],
            "-e", f"RATE={rate}", "/arrivals.js"]


def run(out, schedule):
    if not __debug__ or not (out / "app.go").exists():
        raise ValueError("Use normal Python and the optimistic build")
    r.local = out.resolve()
    trial.space()
    try:
        with redirect_stdout(None):
            r.setup(3)
        read_run.guard()
        trial.postgres()
        trial.role("storage")
        time.sleep(3)
        trial.role("subscriber")
        time.sleep(2)
        r.metrics = trial.get
        assert r.sql("show fsync;show synchronous_commit").splitlines() == ["on", "on"]
        print("fsync on, synchronous_commit on")
        for i, (rate, cap, duration, arm) in enumerate(schedule):
            read_run.guard()
            print("arm", arm, flush=True)
            probe = SimpleNamespace(command=lambda args: command(args, rate),
                                    snapshot=windows_run.snapshot)
            env = ("-e", "OPTIMISTIC_ADD=" + str(int(arm == "B")))
            result = []

            def stage():
                result.append(trial.stage(i, 160, cap, duration, probe, read_run.guard_load,
                                          env, audit_failure=True))

            windows_run.with_pressure(stage)
            if result != [0]:
                raise RuntimeError("k6 failed, stopping after audit")
    finally:
        r.cleanup()


def costs(block, op):
    def snapshot(tag):
        return json.loads(app_windows.line(block, tag))["apps"][0].get(op, {})

    start, end = snapshot("before"), snapshot("after")
    count, duration = json.loads(app_windows.line(block, "http"))[op]["duration"]
    app_budget.require(count == end["Calls"] - start.get("Calls", 0) and count > 0)
    inside = (end["Nanoseconds"] - start.get("Nanoseconds", 0)) / count / 1e6
    return inside, duration - inside


def report(text):
    import re
    from app_budget import APP, check, require
    from app_windows import line, throttle, cpu

    require(__debug__ and "fsync on, synchronous_commit on" in text)
    blocks = text.split("\narm ")[1:]
    schedule = HIGH if "stage 1 160 96 20" in text else LOW
    if len(blocks) == 6 and schedule is LOW:
        failed = blocks.pop()
        result = json.loads(line(failed, "arrival"))
        require(failed.startswith("A\n") and result["rate"] == 1100)
        require(result["drops"] > 0 and not delivered(result, 22000))
        print("Overloaded control, no comparison or SQL audit", result)
    stages = []
    events = total = 0
    for i, (plan, block) in enumerate(zip(schedule, blocks, strict=True)):
        rate, cap, seconds, arm = plan
        require(block.startswith(arm + "\n") and line(block, "stage") == f"{i} 160 {cap} {seconds}")
        row = json.loads(line(block, "arrival"))
        require((row["rate"], row["vus"], row["target"]) == (rate, cap, rate * seconds))
        require(delivered(row, rate * seconds) and 0 < row["used"] <= cap)
        n, k, lookup, commits, history, _ = optimistic.measurements(block)
        require(n == row["completed"] and lookup == (n + k if arm == "A" else 2 * k))
        require(n <= 10 * k <= n + 9 * row["used"])
        pages = json.loads(line(block, "window"))
        require(pages["AddItem"]["equal"]["N"] == lookup - 2 * k)
        require(pages["AddItem"]["fetch"]["N"] == k)
        require(pages["GetCart"]["fetch"]["N"] == pages["GetTotals"]["equal"]["N"] == n)
        check(block, 3 * n + k)
        total += n
        events += commits
        audit = line(block, "audit")
        require(f"'events': {events}," in audit and f"progress {events} " in audit)
        require(re.search(rf"^{events}\|{total}\|{total}\|[\d.]+\|[\d.]+\|0$", block, re.M))
        tails = []
        for op in APP:
            throughput, _, p95, p99, fails = line(block, rf"{cap}\s+{op}").split()
            count = k if op == "CreateCart" else n
            require(fails == "0" and abs(float(throughput) - count / seconds) < .051)
            tails.extend(float(v.removesuffix("ms")) for v in (p95, p99))
        stages.append(dict(valid=(n-k)/n >= .85, lag99=row["lag99"], create=k/n, tails=tails[2:]))
        pressure = json.loads(line(block, "pressure_pct"))
        start, end = [json.loads(line(block, t))["cpu"] for t in ("before", "after")]
        start["k6"], end["k6"] = [cpu(line(block, "cpu_" + t)) for t in ("start", "end")]
        quota = max(throttle(start[t], end[t])["period_pct"] for t in start)
        label = f"|{i}{arm}|"
        def values(seq):
            return "".join(f"{v:.2f}|" for v in seq)
        print("load", label + f'{rate}|{n}|{row["executor"]}|{row["used"]}|{k}|{lookup}|' +
              values([100*k/n, 100*(1-k/n), row["first"], row["lag95"], row["lag99"],
                      row["worst"], n * 1000 / row["elapsed"]]))
        print("tail", label + values(tails))
        print("cost", label + values([x for op in APP for x in costs(block, op)]) +
              values([pressure["cpu_some"], pressure["io_full"], pressure["memory_full"], quota]))
    print("Totals", total, events, events + total * 2)
    for x, y in ((1, 2), (4, 3)):
        a, b = stages[x], stages[y]
        print(x, y, compare(a, b), [round((j/i-1)*100, 2) for i, j in zip(a["tails"], b["tails"])])


if __name__ == "__main__":
    mode, path = sys.argv[1:]
    if mode in ("low", "high"):
        run(Path(path), LOW if mode == "low" else HIGH)
    elif mode == "report":
        report(Path(path).read_text())
    elif mode == "prior":
        for i, block in enumerate(Path(path).read_text().split("\narm ")[1:]):
            print(i, block[0], *(f"{a:.2f}/{b:.2f}" for a, b in
                                 (costs(block, op) for op in app_budget.APP)))
    else:
        raise SystemExit("Use low, high, report or prior")
