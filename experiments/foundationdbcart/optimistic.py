"""Private build overlay for the AddItem experiment."""

import json
import shutil
import subprocess
from pathlib import Path

import read_pages


def overlay(out):
    read_pages.overlay(out)
    target = out / "overlay.json"
    data = json.loads(target.read_text())
    root = "/repo/experiments/foundationdbcart"
    data["Replace"][root + "/_trial/zoptimistic_test.go"] = root + "/_probe/optimistic_test.go"
    shutil.copyfile("_trial/app.go", out / "app.go")
    with open("optimistic.patch") as patch:
        subprocess.run(["patch", "-l", "-s", "-d", out, "-p0"], stdin=patch, check=True)
    data["Replace"][root + "/_trial/app.go"] = "/out/app.go"
    target.write_text(json.dumps(data))


def measurements(block):
    from app_windows import line

    before, after = [json.loads(line(block, k)) for k in ("before", "after")]

    def count(layer, op):
        def calls(snapshot):
            return snapshot[layer][0].get(op, {}).get("Calls", 0)
        return calls(after) - calls(before)

    n = count("apps", "AddItem")
    k = count("apps", "CreateCart")
    lookup = count("rpc", "LookupDecision")
    commits = count("rpc", "CommitDecision")
    history = count("rpc", "ReadHistory")
    page = json.loads(line(block, "window"))["AddItem"]
    assert n == count("apps", "GetCart") == count("apps", "GetTotals")
    assert commits == n + k and history == 2 * n
    assert lookup == k + page["outcome"]["N"]
    return n, k, lookup, commits, history, page["outcome"]["Mean"] / 1000


def run(out):
    import io
    import time
    from contextlib import redirect_stdout
    from types import SimpleNamespace
    import local_commit as trial
    import read_run
    import run as r
    import windows_run

    if not __debug__ or not (out / "app.go").exists():
        raise ValueError("Use normal Python and the optimistic build")
    r.local = out.resolve()
    trial.space()
    probe = SimpleNamespace(command=read_run.command, snapshot=windows_run.snapshot)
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
        plan = [(128, "AB", 10)] + [(v, "ABBA", 20) for v in (32, 128, 256)]
        i = 0
        for vus, order, duration in plan:
            for arm in order:
                read_run.guard()
                print("arm", arm, flush=True)
                buf = io.StringIO()
                try:
                    with redirect_stdout(buf):
                        windows_run.with_pressure(
                            lambda: trial.stage(i, 160, vus, duration, probe, read_run.guard_load,
                                                api_env=("-e", "OPTIMISTIC_ADD=" + str(int(arm == "B")))))
                finally:
                    print(buf.getvalue(), end="", flush=True)
                n, k, lookup, _, _, wait = measurements(buf.getvalue())
                if arm == "A":
                    assert lookup == n + k
                    cost = wait * n / (vus * duration * 1000)
                elif i == 1:
                    hit = (n + k - lookup) / n
                    print("pilot hit and ceiling", hit, cost * hit)
                    assert hit >= .85 and cost * hit > .03
                i += 1
    finally:
        r.cleanup()


if __name__ == "__main__":
    import sys
    run(Path(sys.argv[1]))
