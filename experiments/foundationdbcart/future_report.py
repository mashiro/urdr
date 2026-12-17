"""Rebuild comparison rows and align FDB trace samples with Get completions."""

import json
import math
import sys
from pathlib import Path


def complete_seconds(end, elapsed):
    return range(math.ceil(end - elapsed), math.floor(end))


def parse(path):
    arms = []
    servers = []
    for line in path.read_text().splitlines():
        if line.startswith("server "):
            servers.append(json.loads(line[7:]))
            continue
        if "_test.go:" not in line:
            continue
        message = line.split(": ", 1)[1]
        if message.startswith("interval "):
            _, run, begin, end = message.split()
            arm = {
                "run": int(run),
                "start": int(begin) / 1000,
                "end": int(end) / 1000,
                "seconds": {},
            }
        elif message.startswith("future "):
            _, errors, data = message.split(" ", 2)
            arm.update(errors=int(errors), future=json.loads(data))
        elif message.startswith("second "):
            _, stamp, count, whole, pending = message.split()
            arm["seconds"][int(stamp)] = (int(count), int(whole), int(pending))
        elif message.startswith("sweep "):
            (
                _,
                index,
                http,
                n,
                _duration,
                rate,
                fail,
                conf,
                retries,
                events,
                replays,
                data,
            ) = message.split(" ", 11)
            arm.update(
                path="HTTP" if http == "true" else "direct",
                n=int(n),
                rate=float(rate),
                stats=json.loads(data),
                replays=int(replays),
                conflicts=int(conf),
                retries=int(retries),
            )
            assert int(fail) == 0
            assert int(events) + int(replays) == arm["stats"]["client"]["N"]
            if "future" in arm:
                assert (
                    sum(x[0] for x in arm["seconds"].values())
                    == arm["future"]["whole"]["N"]
                )
            if int(index):
                arms.append(arm)
    return arms, servers


def comparison(arms):
    for a in arms:
        if "future" not in a:
            continue
        b = next(
            b
            for b in arms
            if b["run"] == {2: 1, 3: 4}[a["run"]]
            and b["n"] == a["n"]
            and b["path"] == a["path"]
        )
        c = a["stats"]["client"]
        d = b["stats"]["client"]
        f = a["future"]
        r = a["stats"]["residual"]
        whole = f["whole"]
        yield [
            a["run"],
            a["path"],
            a["n"],
            f"{b['rate']:.0f}/{a['rate']:.0f}",
            f"{d['P95'] / 1000:.1f}/{c['P95'] / 1000:.1f}",
            f"{whole['Mean'] * whole['N'] / (r['Mean'] * r['N']):.2%}",
            f"{f['submit']['Mean']:.1f}",
            f"{f['pending']['Mean'] / 1000:.2f}",
            f"{f['resume']['Mean'] / 1000:.2f}",
            f"{whole['Mean'] / 1000:.2f}",
            f"{whole['P95'] / 1000:.1f}/{whole['P99'] / 1000:.1f}",
        ]


def aligned(arms, servers):
    for p in sorted(servers, key=lambda x: x["time"]):
        if "TxnCommitIn" not in p or p["elapsed"] < 4:
            continue
        t = p["time"]
        logs = [
            s
            for s in servers
            if s["role"] == "TLogMetrics" and abs(t - s["time"]) < 0.25
        ]
        for a in arms:
            if not a["seconds"] or t - p["elapsed"] < a["start"] or t > a["end"]:
                continue
            buckets = [a["seconds"][x] for x in complete_seconds(t, p["elapsed"])]
            count, whole, pending = map(sum, zip(*buckets, strict=True))
            gap = max(
                (s["Version"] - s["QueueCommittedVersion"] for s in logs), default=None
            )
            byte_gap = max(
                (s["BytesInput"] - s["BytesDurable"] for s in logs), default=None
            )
            yield [
                f"{t:.2f}",
                a["run"],
                a["path"],
                a["n"],
                count,
                f"{whole / count / 1e6:.2f}",
                f"{pending / count / 1e6:.2f}",
                p["TxnCommitIn"] - p["TxnCommitOut"],
                p["CommitBatchIn"] - p["CommitBatchOut"],
                len(logs),
                gap,
                byte_gap,
            ]


if __name__ == "__main__":
    arms, servers = parse(Path(sys.argv[1]))
    assert len(arms) == 16
    for group in (comparison(arms), aligned(arms, servers)):
        for row in group:
            print("|" + "|".join(map(str, row)) + "|")
        print()
