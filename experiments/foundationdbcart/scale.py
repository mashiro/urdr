"""Measure a fresh four/three FDB or two/one active gateway control."""

import collections
import concurrent.futures
import json
import statistics
import sys

import run as r
import tune


def usage(name):
    stat = r.docker("exec", name, "cat", "/sys/fs/cgroup/cpu.stat")
    return name[len(r.net) :], {
        k: int(v) for k, v in (line.split() for line in stat.splitlines())
    }


def stats():
    with concurrent.futures.ThreadPoolExecutor(len(r.names)) as pool:
        return dict(pool.map(usage, r.names))


def receipts():
    return collections.Counter(r.sql("select lag_ms from receipts").splitlines())


def run(binary, nodes, active, levels):
    assert nodes in (3, 4) and active in (1, 2)
    r.setup(nodes)
    tune.replicas(binary, active)
    tune.gateways = [r.endpoint("storage" + str(i)) for i in range(2)]
    r.metrics = tune.combined
    print(
        "configuration",
        binary,
        nodes,
        active,
        r.net,
        r.sql("show fsync;show synchronous_commit"),
        flush=True,
    )
    tune.stage(32, 15)
    prev = receipts()
    for level in levels:
        before = stats()
        tune.stage(level, 60)
        after = stats()
        print(
            "cpu",
            json.dumps(
                {
                    n: {k: v - before[n][k] for k, v in st.items()}
                    for n, st in after.items()
                }
            ),
        )
        final = receipts()
        assert not prev - final
        rows = list(map(float, (final - prev).elements()))
        q = statistics.quantiles(rows, n=100, method="inclusive")
        print("stageLag", len(rows), q[94], q[98], flush=True)
        prev = final
        counts = []
        for addr in tune.gateways:
            r.storage = addr
            counts.append(tune.original()["events"])
        print("gatewayEvents", counts, flush=True)
        assert all(c > 0 for c in counts[:active]) and not any(counts[active:])


if __name__ == "__main__":
    try:
        run(
            sys.argv[1],
            int(sys.argv[2]),
            int(sys.argv[3]),
            list(map(int, sys.argv[4:])),
        )
    finally:
        r.cleanup()
