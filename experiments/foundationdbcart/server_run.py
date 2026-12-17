"""Offline direct trials. One invocation owns one fresh cluster."""

import json
import sys
import time

import local_commit as local
import run as r


def traced_db(i):
    ip = r.base + str(i + 2)
    r.start(
        f"db{i}",
        2,
        "1g",
        "--ip",
        ip,
        "-v",
        f"{r.local}/sync.so:/sync.so:ro",
        r.image,
        "sh",
        "-ec",
        f"echo {r.cluster} >/tmp/fdb.cluster; export LD_PRELOAD=/sync.so; "
        f"exec fdbserver -C /tmp/fdb.cluster -p {ip}:4500 -i {i:016x} "
        "-d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB",
        volume="/data",
    )


def audit(log):
    lines = [line.split("sweep ")[1] for line in log.splitlines() if ": sweep " in line]
    n = sum(json.loads(line[line.index("{") :])["client"]["N"] for line in lines)
    local.postgres()
    local.role("storage")
    time.sleep(3)
    local.role("subscriber")
    time.sleep(2)
    print("SQL", r.sql("show fsync;show synchronous_commit"))
    for _ in range(240):
        if int(r.sql("select coalesce(max(received),0) from progress")) >= n:
            break
        time.sleep(0.5)
    row = r.sql("""select count(*),sum(quantity),(select sum(items) from totals),
        (select received from progress),(select stamp from progress),
        count(*) filter(where quantity<>1 or sku<>'sku-0001-a') from receipts""")
    print("audit", n, row)
    print(r.cli("get progress"))
    fields = row.split("|")
    assert list(map(int, fields[:4])) == [n] * 4 and fields[5] == "0"


def measure(out, trace, levels):
    if trace:
        r.db = traced_db
    local.space()
    r.setup(3)
    r.start(
        "vm",
        1,
        "64m",
        r.image,
        "sh",
        "-ec",
        """
        while true; do
            echo $(date +%s.%N) $(head -1 /proc/stat) $(grep MemAvailable /proc/meminfo) $(df -k / | tail -1)
            sleep 1
        done""",
    )
    command = (
        f"echo {r.cluster} >/tmp/fdb.cluster; /test -test.v -test.run=^TestLocalSweep$"
    )
    if trace:
        command += "; grep -hE 'CommitDebug|CommitAttachID|cart[0-9]' /tmp/trace*.xml"
    r.start(
        "client",
        3,
        "1g",
        "-e",
        "LOCAL_SWEEP=1",
        "-e",
        f"STAGES={levels}",
        "-e",
        f"TRACE_SAMPLES={int(trace)}",
        "-v",
        f"{r.local}/server:/test:ro",
        r.image,
        "sh",
        "-ec",
        command,
    )
    status = r.docker("wait", r.net + "client")
    log = r.docker("logs", r.net + "client")
    (out / "client").write_text(log)
    (out / "vm").write_text(r.docker("logs", r.net + "vm"))
    local.space()
    print(*[line for line in log.splitlines() if ": sweep " in line], sep="\n")
    if status != "0" or "PASS" not in log:
        raise RuntimeError(log[-500:])
    if trace:
        for i in range(1, 4):
            name = r.net + "db" + str(i)
            for file, cmd in [
                ("sync", "cat /dev/shm/syncs"),
                (
                    "xml",
                    """grep -hE 'Type="(CommitDebug|CommitAttachID|StorageMetrics|TLogMetrics|ProxyMetrics)"' /tmp/trace*.xml""",
                ),
            ]:
                (out / f"{file}{i}").write_text(
                    r.docker("exec", name, "sh", "-ec", cmd)
                )
    audit(log)
    local.space()


if __name__ == "__main__":
    _, name, mode, levels = sys.argv
    out = r.local / name
    out.mkdir()
    try:
        measure(out, mode == "trace", levels)
    finally:
        r.cleanup()
