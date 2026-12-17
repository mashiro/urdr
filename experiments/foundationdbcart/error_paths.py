"""Offline error attribution and cross-App replay on fresh local clusters."""
import concurrent.futures
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

import drain
import live_recovery as live
import partitioned as p
import run as r

CODES = {"ok", "internal", "unknown", "invalid_argument", "aborted",
         "unavailable", "canceled", "deadline_exceeded", "data_loss"}
TOKEN = r"s1\.[A-Za-z0-9_-]{27}\.[A-Za-z0-9_-]{2,20}"
KEY = r"(live-[0-9]{1,3}|race-[1-5]|stale|offline|late|lost)"
STEPS = {"lookup", "commit", "conflict", "retry", "fdb", "app", "stored", "http200"}


def decode(raw, exit_code):
    body, _, http = raw.rpartition("\n")
    status = int(http) if re.fullmatch("[0-9]{3}", http) else 0
    if exit_code:
        return status, "timeout" if exit_code == 28 else "transport", {}
    try:
        obj = json.loads(body)
    except ValueError:
        obj = None
    if isinstance(obj, dict):
        version, token = obj.get("version"), obj.get("token")
        if (status == 200 and re.fullmatch("[1-9][0-9]{0,10}", str(version))
                and isinstance(token, str) and re.fullmatch(TOKEN, token)):
            return status, "ok", dict(version=str(version), token=token)
        code = obj.get("code")
        if status >= 400 and isinstance(code, str) and code in CODES - {"ok"}:
            return status, code, {}
    return status, "unclassified", {}


def reason(errors):
    if len(errors) != 5 or not set(errors) <= {"aborted", "unavailable"}:
        return "unresolved"
    return {"aborted": "conflict-limit", "unavailable": "unavailable-limit"}.get(
        errors[0], "unresolved") if len(set(errors)) == 1 else "mixed-limit"


PUBLIC = {"stale": (409, "aborted", "cart version conflict"),
          "offline": (503, "unavailable", "cart storage unavailable")}


def check_public(raw, key):
    status, code, message = PUBLIC[key]
    body, _, http = raw.rpartition("\n")
    assert http == str(status) and json.loads(body) == {"code": code, "message": message}


def request(key, app=0, quantity=1, deadline=False, public=False):
    assert re.fullmatch(KEY, key)
    headers = ["-H", "Connect-Timeout-Ms: 200"] if deadline else []
    if public:
        headers.append("--include")
    data = dict(cartId=live.cart, commandId=key, sku=key, quantity=quantity)
    a = live.now()
    result = subprocess.run([
        "docker", "exec", live.ids["api0"], "curl", "-s", "--max-time", "5",
        "-H", "Content-Type: application/json", "-H", "Connect-Protocol-Version: 1",
        *headers, "-w", "\\n%{http_code}", "-d", json.dumps(data),
        f"http://api{app}:8080/urdrtest.load.v1.LoadService/AddItem",
    ], capture_output=True, text=True)
    b = live.now()
    raw = result.stdout
    if public:
        head, _, raw = raw.partition("\n\n")
        assert head.startswith("HTTP/") and "probe-private" not in head.lower()
        check_public(raw, key)
        print("checked public response", key)
    http, code, reply = decode(raw, result.returncode)
    print("reply", key, app, a, b, http, code, json.dumps(reply))
    if code == "ok":
        live.acknowledged.append(key)
    return dict(key=key, app=app, start=a, end=b, http=http, code=code, **reply)


def traces():
    result = {}
    for name in ("storage", "api0", "api1"):
        lines = live.docker("logs", live.inspect(name)["Id"], stderr=subprocess.DEVNULL)
        for line in lines.splitlines():
            if not line.startswith("probe "):
                continue
            _, key, step, code, *token = line.split()
            assert re.fullmatch(KEY, key) and step in STEPS and code in CODES
            assert not token or (len(token) == 1 and re.fullmatch(TOKEN, token[0]))
            result.setdefault(key, []).append([step, code, *token])
    return result


def report(phase, rows, before):
    after = traces()
    for row in rows:
        key = row["key"]
        # Gateway events and App events are read from different containers.
        # Subtract the previous prefix per source, never infer global order.
        events = []
        for app in (False, True):
            old = [e for e in before.get(key, []) if (e[0] == "app") == app]
            new = [e for e in after.get(key, []) if (e[0] == "app") == app]
            assert new[:len(old)] == old
            events.extend(new[len(old):])
        steps = [e[0] for e in events]
        errors = [e[1] for e in events if e[0] in ("lookup", "commit") and e[1] != "ok"]
        row.update(phase=phase, events=events, lookups=steps.count("lookup"),
                   commits=steps.count("commit"), conflicts=steps.count("conflict"),
                   retries=steps.count("retry"), limit=reason(errors))
        print("request", json.dumps(row, separators=(",", ":")))
        if row["code"] == "ok":
            assert row["http"] == 200 and ["app", "ok", row["token"]] in events
            assert any(e[0] in ("lookup", "commit") and e[2:] == [row["token"]] for e in events)
    return after


def snapshot(keys, seed):
    n = live.audit()
    rows = r.sql("select sku,quantity from receipts where sku <> '' and length(sku)<32").splitlines()
    committed = live.receipt_ids(rows)
    assert committed <= keys and n == seed + len(committed)
    print("snapshot", n, sorted(committed))
    return committed


def reconcile(rows, seed, before):
    keys = {row["key"] for row in rows}
    committed = snapshot(keys, seed)
    assert all(row["key"] in committed for row in rows if row["code"] == "ok")
    for row in rows:
        key = row["key"]
        if key in committed and row["code"] != "ok":
            stored = [e[2] for e in row["events"] if len(e) == 3 and e[0] in ("stored", "commit")]
            if stored:
                row["token"] = stored[0]
    replay = []
    for i, key in enumerate(sorted(keys)):
        if i % 20 == 0:
            live.guard()
        replay.append(request(key, 1))
    after = report("replay", replay, before)
    by_id = {row["key"]: row for row in rows}
    for row in replay:
        old = by_id[row["key"]]
        assert row["code"] == "ok" and row["lookups"] == 1
        assert row["commits"] == int(row["key"] not in committed)
        for field in ("version", "token"):
            if field in old:
                assert old[field] == row[field]
    assert len({row["token"] for row in replay}) == len(keys)
    assert snapshot(keys, seed) == keys
    again = [request(row["key"]) for row in replay if row["key"] not in committed]
    if again:
        report("confirm", again, after)
        for row in again:
            prior = next(x for x in replay if x["key"] == row["key"])
            assert row["commits"] == 0 and row["token"] == prior["token"]
            assert row["version"] == prior["version"]
        assert snapshot(keys, seed) == keys
    expected = baseline | {k: 1 for k in keys}
    for i in range(2):
        assert drain.post(i, "GetCart", cartId=live.cart)["lines"] == expected
        assert drain.post(i, "GetTotals", cartId=live.cart)["items"] == sum(expected.values())
    print("latest both", sum(expected.values()))


def control(public=False):
    live.cart = drain.post(0, "CreateCart", commandId="control")["cartId"]
    rows = [request(k, deadline=k == "late", public=public and k in PUBLIC)
            for k in ("stale", "offline", "lost", "late")]
    time.sleep(.5)
    initial = traces()
    for n in range(1, 6):
        key = "race-"+str(n)
        token, = [e[2] for e in initial[key] if e[0] == "http200"]
        rows.append(dict(key=key, app=1, http=200, code="ok", token=token))
    before = report("control", rows, {})
    live.guard()
    reconcile(rows, 1, before)
    stale, unavailable, lost, late = rows[:4]
    assert stale["limit"] == "conflict-limit" and stale["conflicts"] == 5
    assert unavailable["limit"] == "unavailable-limit" and unavailable["commits"] == 0
    assert sum(e[0] == "fdb" for e in unavailable["events"]) == 5
    for v in rows[:3]:
        expected = PUBLIC[v["key"]][:2] if public and v["key"] in PUBLIC else (500, "internal")
        assert (v["http"], v["code"]) == expected
    assert lost["token"] and (late["http"], late["code"]) == (504, "deadline_exceeded")
    traces_before_change = traces()
    changed = request("lost", 1, quantity=2)
    report("changed", [changed], traces_before_change)
    assert (changed["http"], changed["code"]) == (400, "invalid_argument")


def drive():
    with concurrent.futures.ThreadPoolExecutor(12) as pool:
        futures = []
        for i in range(100):
            time.sleep(max(0, i/2-live.now()))
            if live.now() > i/2+.25:
                print("miss", i)
                continue
            futures.append(pool.submit(request, "live-"+str(i)))
    return [f.result() for f in futures]


def fault():
    global baseline
    live.target = r.base+"16:4500"
    live.coords = set(r.cluster.split("@")[1].split(","))
    live.cart, keys = live.seed()
    baseline = drain.post(0, "GetCart", cartId=live.cart)["lines"]
    print("cart", live.cart)
    live.origin = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        future = pool.submit(drive)
        killed, restored = live.exercise(keys)
        healthy = live.recover()
        rows = future.result()
    for lo, hi in ((0, killed), (killed, restored), (restored, live.now()+1)):
        print("window", lo, hi, live.window([(v["start"], v["end"], v["code"]) for v in rows], lo, hi))
    before = report("fault", rows, {})
    reconcile(rows, p.SEED, before)
    assert healthy and drain.paired(keys, p.owners(list(keys)), live.coords | {live.target})
    assert len(rows) == 100


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 3 or sys.argv[2] not in ("control", "public", "fault"):
        raise SystemExit("python3 -B -u error_paths.py BUILD control|public|fault")
    assert not os.getenv("DOCKER_HOST")
    assert live.docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}").startswith("unix:///")
    assert shutil.disk_usage(".").free >> 30 >= 16
    r.local = Path(sys.argv[1]).resolve()
    baseline = {}
    signal.signal(signal.SIGALRM, lambda *_: sys.exit("trial timeout"))
    signal.alarm(540 if sys.argv[2] == "fault" else 120)
    live.epoch = time.time()
    try:
        live.setup()
        live.first = drain.identities()
        print("fixed", live.first)
        live.origin = time.monotonic()
        if sys.argv[2] != "fault":
            control(public=sys.argv[2] == "public")
        else:
            fault()
        assert live.first == drain.identities()
        print("verified", live.g.get("storage", "readyz"))
    finally:
        signal.alarm(0)
        live.cleanup()
        live.trial.space()
