"""Build both binaries and exercise an isolated cluster. Run from the repository root."""
import argparse
import collections
import concurrent.futures
import hashlib
import http.client
import json
import os
import pathlib
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

root = pathlib.Path(__file__).resolve().parents[2]
os.chdir(root)
project = f"urdr-e2e-{os.getpid()}"
compose = ["docker", "compose", "-f", "tests/cluster/compose.yaml", "-p", project]


def run(*args, **kw):
    return subprocess.check_output(args, text=True, **kw).strip()


def dc(*args):
    return run(*compose, *args)


def sql(db, query):
    return dc("exec", "-T", db, "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-Atc", query)


def admin(*args):
    return dc("exec", "-T", "server", "/urdr", "cluster", *args)


def until(test, timeout=60):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if test():
                return
        except (OSError, subprocess.CalledProcessError):
            pass
        time.sleep(.2)
    raise TimeoutError(test)


def build():
    arch = run("docker", "info", "--format", "{{.Architecture}}")
    env = dict(os.environ, GOOS="linux", GOARCH={"aarch64": "arm64", "x86_64": "amd64"}[arch], CGO_ENABLED="0")
    for name, package in [("urdr", "./cmd/urdr"), ("app", "./examples/cart/cmd/cluster")]:
        run("go", "build", "-o", "bin/cluster/" + name, package, env=env)


apps = ["left", "right"]
urls = {}
ledger = {}
totals = collections.Counter()


def request(app, path, timeout=12, **params):
    url = urls[app] + "/" + path + "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, b"" if path == "add" else None, timeout) as resp:
        return resp.read().decode()


def add(app, cart, key, n=1):
    result = request(app, "add", cart=cart, id=key, n=n)
    if key in ledger:
        assert ledger[key] == result
    else:
        ledger[key] = result
        totals[cart] += 1
    return result


def identity():
    return [run("docker", "inspect", "--format", "{{.State.Pid}} {{.State.StartedAt}}", dc("ps", "-q", app))
            + " " + hashlib.sha256(dc("exec", "-T", app, "env").encode()).hexdigest() for app in apps]


def phase(label, change=None):
    count, rate = 240, 40
    start = time.monotonic()

    def one(i):
        before = time.monotonic()
        add(apps[i % 2], str(i % 24), label + str(i))
        return (time.monotonic() - before) * 1000

    with concurrent.futures.ThreadPoolExecutor(12) as pool:
        jobs = []
        for i in range(count):
            time.sleep(max(0, start + i / rate - time.monotonic()))
            jobs.append(pool.submit(one, i))
            if i == 20 and change:
                transition = pool.submit(change)
        if change:
            transition.result()
        failed = [j.exception() for j in jobs if j.exception()]
        samples = sorted(j.result() for j in jobs if not j.exception())
    elapsed = time.monotonic() - start
    until(lambda: int(sql("projection", "select count(*) from lines")) == len(ledger))
    lag = sql("projection", "select round(percentile_cont(.95) within group(order by lag_ms)::numeric,2) from lines where phase='" + label + "'")
    print(label, "ops/s %.2f p95 %.2f ms p99 %.2f ms errors %d delivery p95 %s ms" %
          (len(samples)/elapsed, samples[int(len(samples)*.95)], samples[int(len(samples)*.99)], len(failed), lag), flush=True)
    assert not failed, failed[:3]


def measure(label, change=None):
    sql("projection", "alter table lines alter column phase set default '" + label + "'")
    phase(label, change)


def rpc(host, method, **fields):
    url = "http://" + dc("port", host, "8080") + "/urdr.v1.ClusterService/" + method
    req = urllib.request.Request(url, json.dumps(fields).encode(), {"Content-Type": "application/json", "Connect-Protocol-Version": "1"})
    with urllib.request.urlopen(req, timeout=4) as response:
        return json.load(response)


def disconnect():
    # Close a real HTTP connection before reading the command response.
    client = http.client.HTTPConnection(urls["left"].split("//")[1], timeout=5)
    client.request("POST", "/add?cart=11&id=lost&n=1", b"")
    until(lambda: request("right", "state", cart="11") == "1 1")
    client.close()
    result = add("right", "11", "lost")
    assert result.split()[0] == "1"
    first = rpc("server", "Pull", subscriber="abandoned")
    assert first["records"][0]["position"] == result.split()[1]
    dc("restart", "-t", "1", "server")
    until(lambda: request("left", "state", cart="11"))
    until(lambda: sql("directory", "select expires<now() from urdr_grants where subscriber='abandoned'") == "t")
    try:
        rpc("replica", "Ack", subscriber="abandoned", grantId=first["grantId"])
        raise AssertionError("expired acknowledgement accepted")
    except urllib.error.HTTPError as e:
        assert json.load(e)["code"] == "aborted"
    second = rpc("replica", "Pull", subscriber="abandoned")
    assert second["records"] == first["records"] and second["grantId"] != first["grantId"]
    rpc("replica", "Ack", subscriber="abandoned", grantId=second["grantId"])
    print("Recovered lost response and redelivered unacknowledged event across replicas")


def main(retire_founder):
    retiring, survivor = ("db-1", "db-2") if retire_founder else ("db-2", "db-1")
    build()
    dc("up", "-d", "--wait", "directory", "db-1", "db-2", "projection")
    sql("projection", "create table lines(pos text primary key,cart text,version bigint,quantity int,lag_ms numeric,phase text,unique(cart,version))")
    dc("up", "-d", "server", *apps)
    dc("up", "-d", "replica")
    for app in apps:
        urls[app] = "http://" + dc("port", app, "8080")
        for db in ["directory", "db-1", "db-2"]:
            ip = run("docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", dc("ps", "-q", db))
            assert ip
            dc("exec", "-T", app, "bash", "-c", 'if timeout 1 bash -c "echo >/dev/tcp/$1/5432" 2>/dev/null; then exit 1; fi', "probe", ip)
    until(lambda: request("left", "state", cart="11") == "0 0")
    initial = identity()
    print("App PIDs, start times and configuration hashes", initial, flush=True)
    disconnect()
    old = add("left", "11", "old")
    measure("one")
    before_move = rpc("server", "ReadHistory", streamId="11")["throughVersion"]
    measure("expand", lambda: admin("add", "db-2", "--dsn-env", "DATABASE_2_URL"))
    until(lambda: admin("status").count("buckets=6 moving=0") == 2)
    print(admin("status"))
    try:
        rpc("replica", "CommitDecision", streamId="11", expectedVersion=before_move,
            command="stale", commandId="stale")
        raise AssertionError("pre-move decision accepted after conflicting writes")
    except urllib.error.HTTPError as e:
        assert json.load(e)["code"] == "aborted"
    measure("two")
    assert rpc("replica", "ReadHistory", streamId="11")["throughVersion"] == str(totals["11"])
    for db in ["db-1", "db-2"]:
        assert int(sql(db, "select count(*) from urdr_events")) > 0
        assert sql(db, "select count(*) from urdr_partitions where state='active'") == "6"
    moved = add("right", "11", "moved")
    assert sql("db-2", "select count(*) from urdr_events where stream_id='11'") != "0"
    dc("stop", "-t", "1", "directory")
    version, token = add("left", "11", "offline-directory").split()
    assert request("right", "state", cart="11") == f"{version} {version}"
    receipt = f"select count(*) from lines where cart='11' and version={int(version)}"
    assert sql("projection", receipt) == "0"
    dc("start", "--wait", "directory")
    request("right", "wait", token=token)
    assert sql("projection", receipt) == "1"
    print("Directory recovered, offline write acknowledged and projected once")
    for db, other in [("db-2", "db-1"), ("db-1", "db-2")]:
        good = sql(other, "select stream_id from urdr_events where exists(select from urdr_partitions where state='active' and urdr_partitions.stream_id=urdr_partition_id(urdr_events.stream_id)) limit 1")
        unavailable = sql(db, "select stream_id from urdr_events where exists(select from urdr_partitions where state='active' and urdr_partitions.stream_id=urdr_partition_id(urdr_events.stream_id)) limit 1")
        dc("stop", "-t", "1", db)
        try:
            request("left", "state", cart=unavailable)
            raise AssertionError("unavailable bucket served from another database")
        except urllib.error.HTTPError as e:
            assert e.code == 503
        add("right", good, "offline-" + db)
        dc("start", "--wait", db)
    dc("up", "-d", "third")
    urls["third"] = "http://" + dc("port", "third", "8080")
    add("third", "11", "third")
    dc("stop", "-t", "1", "third")
    dc("restart", "-t", "1", "server")
    until(lambda: request("left", "state", cart="11"))
    measure("drain", lambda: admin("remove", retiring))
    until(lambda: f"{retiring} detached" in admin("status"))
    settled = admin("status")
    print(settled)
    if retire_founder:
        assert f"name: {retiring}" in dc("exec", "-T", "server", "cat", "/demo/urdr.yaml")
    dc("stop", "-t", "1", retiring)
    dc("restart", "-t", "1", "server", "replica")
    until(lambda: request("right", "state", cart="11"))
    until(lambda: rpc("replica", "ReadHistory", streamId="11"))
    assert admin("status") == settled
    print(f"{retiring} remained detached and membership generations unchanged after both restarts")
    assert identity() == initial
    print("App identities unchanged")
    assert add("right", "11", "old") == old
    assert add("left", "11", "moved") == moved
    for value in (old, moved):
        request("left", "wait", token=value.split()[1])
    try:
        add("right", "11", "moved", 2)
        raise AssertionError("mutated payload accepted")
    except urllib.error.HTTPError as e:
        assert e.read().strip() == b"invalid_argument"
    assert rpc("replica", "ReadHistory", streamId="11")["throughVersion"] == str(totals["11"])
    measure("retired")
    assert sql(survivor, "select count(*) from urdr_commands") == str(len(ledger))
    assert sql("projection", "select sum(quantity) from lines") == str(len(ledger))
    assert len(set(ledger.values())) == len(ledger)
    for cart, count in totals.items():
        assert request("left", "state", cart=cart) == f"{count} {count}"
    print("verified", len(ledger), "commands and receipts", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--retire-founder", action="store_true",
                        help="retire the database still named in the initial YAML")
    args = parser.parse_args()
    try:
        main(args.retire_founder)
    except Exception:
        print(dc("logs", "--tail", "10", "server"))
        raise
    finally:
        dc("down", "-v", "--remove-orphans")
