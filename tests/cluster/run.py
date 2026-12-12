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
import tempfile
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
        run("go", "build", "-o", os.path.join(os.environ["URDR_DEMO_BIN"], name), package, env=env)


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


def rpc_log():
    return dc("exec", "-T", "gateway", "cat", "/tmp/rpc.log").splitlines()


def phase(label, change=None, count=240, rate=40, carts=24, seeded=0):
    offset = len(rpc_log())
    start = time.monotonic()

    def one(i):
        before = time.monotonic()
        add(apps[i % 2], str(i % carts), label + str(i))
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
    rows = rpc_log()[offset:]
    history = [int(row.split()[2]) for row in rows if "/ReadHistory " in row]
    commits = collections.Counter(row.split()[-1] for row in rows if "/CommitDecision 200 " in row)
    print(label, "commits", commits, "history requests", len(history), "body bytes", sum(history), flush=True)
    assert samples, failed[:3]
    if failed:
        raise AssertionError([(str(e), e.read() if isinstance(e, urllib.error.HTTPError) else None)
                              for e in failed[:3]])
    if label in ("short", "long", "two", "retired"):
        assert len(commits) == 2, commits
    until(lambda: int(sql("projection", "select count(*) from lines")) == len(ledger) + seeded)
    lag = sql("projection", "select round(percentile_cont(.95) within group(order by lag_ms)::numeric,2) from lines where phase='" + label + "'")
    print(label, "ops/s %.2f p95 %.2f ms p99 %.2f ms errors %d delivery p95 %s ms" %
          (len(samples)/elapsed, samples[int(len(samples)*.95)], samples[int(len(samples)*.99)], len(failed), lag), flush=True)


def measure(label, change=None, **load):
    sql("projection", "alter table lines alter column phase set default '" + label + "'")
    phase(label, change, **load)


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


def failover():
    dc("stop", "-t", "0", "replica")
    offset = len(rpc_log())
    until(lambda: sum("/CommitDecision 200 " in line for line in rpc_log()[offset:]) >= 10, 5)
    dc("start", "replica")
    until(lambda: rpc("replica", "ReadHistory", streamId="11"))
    offset = len(rpc_log())
    until(lambda: len({line.split()[-1] for line in rpc_log()[offset:]
                       if "/CommitDecision 200 " in line}) == 2, 5)


def interrupt(*change):
    # Hold staging so a fast machine cannot finish the move before the crash.
    with subprocess.Popen([*compose, "exec", "-T", "directory", "psql", "-XAtq",
                           "-v", "ON_ERROR_STOP=1", "-U", "postgres"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as lock:
        lock.stdin.write("BEGIN; LOCK urdr_transfers IN ACCESS EXCLUSIVE MODE; SELECT 'held';\n")
        lock.stdin.flush()
        assert lock.stdout.readline().strip() == "held"
        admin(*change)
        until(lambda: "moving=0 " not in admin("status"))
        print("Interrupted", change[0], admin("status"), flush=True)
        dc("kill", "server", "replica")
        dc("start", "server", "replica")
        until(lambda: "moving=0 " not in admin("status"))
        lock.stdin.close()
        assert lock.wait(timeout=5) == 0


def main(retire_founder, benchmark):
    retiring, survivor = ("db-1", "db-2") if retire_founder else ("db-2", "db-1")
    build()
    dc("up", "-d", "--wait", "directory", "db-1", "db-2", "projection")
    sql("projection", "create table lines(pos text primary key,cart text,version bigint,quantity int,lag_ms numeric,phase text,unique(cart,version))")
    dc("up", "-d", "server")
    dc("up", "-d", "replica")
    dc("up", "-d", "gateway", *apps)
    for app in apps:
        urls[app] = "http://" + dc("port", app, "8080")
        for db in ["directory", "db-1", "db-2"]:
            ip = run("docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", dc("ps", "-q", db))
            assert ip
            dc("exec", "-T", app, "bash", "-c", 'if timeout 1 bash -c "echo >/dev/tcp/$1/5432" 2>/dev/null; then exit 1; fi', "probe", ip)
    until(lambda: request("left", "state", cart="11") == "0 0")
    # Wrong layouts must fail before the CLI can change this directory.
    dc("exec", "-T", "server", "sh", "-ec",
       "sed 's/buckets: 12/buckets: 13/' urdr.yaml >/tmp/stale.yaml; "
       "if /urdr cluster add stale --config /tmp/stale.yaml --dsn-env STALE 2>/tmp/error; then exit 1; fi; "
       "grep -q 'layout mismatch' /tmp/error")
    initial = identity()
    print("App PIDs, start times and configuration hashes", initial, flush=True)
    if benchmark:
        measure("short", count=2700, rate=60, carts=900)
        # Seed long streams through the same fenced protocol outside the window.
        event = rpc("server", "ReadHistory", streamId="0")["records"][0]["event"]
        for i in range(6):
            rpc("server", "CommitDecision", streamId=str(i), expectedVersion=totals[str(i)],
                command="seed", commandId="seed", events=[event] * 1536)
        until(lambda: int(sql("projection", "select count(*) from lines")) == len(ledger) + 6 * 1536)
        measure("long", count=2700, rate=60, carts=6, seeded=6 * 1536)
        assert identity() == initial
        return
    disconnect()
    # Two clients race the same identity. Both must observe the same outcome.
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        attempts = [pool.submit(request, app, "add", cart="11", id="old", n=1) for app in apps]
        old = add("left", "11", "old")
        assert all(job.result() == old for job in attempts)
    assert old.split()[0] == "2"
    measure("one", failover)
    before_move = rpc("server", "ReadHistory", streamId="11")["throughVersion"]
    measure("expand", lambda: interrupt("add", "db-2", "--dsn-env", "DATABASE_2_URL"))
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
        status = admin("status")
        assert "health=unavailable" in status and "lag=unknown" in status, status
        assert "postgres://" not in status and "demo" not in status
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
    measure("drain", lambda: interrupt("remove", retiring))
    until(lambda: f"{retiring} detached" in admin("status"))
    until(lambda: admin("status").count('subscriber="lines" lag=0 ') == 2)
    settled = admin("status")
    print(settled)
    if retire_founder:
        assert f"name: {retiring}" in dc("exec", "-T", "server", "cat", "/demo/urdr.yaml")
    dc("stop", "-t", "1", retiring)
    dc("restart", "-t", "1", "server", "replica")
    until(lambda: request("right", "state", cart="11"))
    until(lambda: rpc("replica", "ReadHistory", streamId="11"))
    until(lambda: admin("status") == settled)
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
    receipts = set(sql("projection", "select version || ' ' || pos from lines").splitlines())
    assert len(receipts) == len(ledger) and receipts == set(ledger.values())
    until(lambda: admin("status").count('subscriber="lines" lag=0 ') == 2)
    for cart, count in totals.items():
        assert request("left", "state", cart=cart) == f"{count} {count}"
    print("verified", len(ledger), "commands and receipts", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--retire-founder", action="store_true",
                        help="retire the database still named in the initial YAML")
    parser.add_argument("--benchmark", action="store_true")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix=project) as binaries:
        os.environ["URDR_DEMO_BIN"] = binaries
        try:
            main(args.retire_founder, args.benchmark)
        except Exception:
            print(dc("logs", "--tail", "10", "server", "replica"))
            raise
        finally:
            dc("down", "-v", "--remove-orphans")
