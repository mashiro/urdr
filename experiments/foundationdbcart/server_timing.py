"""Reconstruct sampled paths on the Docker VM clock."""

import itertools
import math
import sys
from bisect import bisect_right
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from statistics import mean
from xml.etree import ElementTree

from future_report import parse


def active(t, spans):
    """Test membership in sorted disjoint half-open intervals."""
    i = bisect_right(spans, (t, math.inf))
    return i > 0 and spans[i - 1][1] > t


def union(spans):
    merged = []
    for a, b in sorted(spans):
        if merged and merged[-1][1] >= a:
            a, previous = merged.pop()
            b = max(previous, b)
        merged.append((a, b))
    return merged


def overlap(start, end, spans):
    total = 0
    # The caller supplies the sorted union.
    first = max(0, bisect_right(spans, (start, math.inf)) - 1)
    for i in range(first, len(spans)):
        a, b = spans[i]
        if a >= end:
            break
        total += max(0, min(end, b) - max(start, a))
        start = max(start, b)
        if start >= end:
            break
    return total


def split(times):
    parts = [b - a for a, b in itertools.pairwise(times)]
    return parts if min(parts) >= 0 else None


class Trace:
    def __init__(self):
        self.links = defaultdict(set)
        self.points = defaultdict(dict)
        self.host = {}
        self.sync = defaultdict(list)
        self.samples = {}

    def only(self, key):
        (child,) = self.links[key]
        return child

    def logs(self, batch):
        return [
            k for k in self.links[batch] if "TLog.tLogCommit.After" in self.points[k]
        ]

    def load(self, path):
        for i in range(4):
            name = f"xml{i}" if i else "client"
            for line in (path / name).read_text().splitlines():
                if line.startswith("sample "):
                    _, key, a, b, c, ok = line.split()
                    if ok == "true":
                        self.samples[key] = tuple(map(int, (a, b, c)))
                if not line.startswith("<Event"):
                    continue
                e = ElementTree.fromstring(line).attrib
                k = e["ID"]
                if e["Type"] == "TransactionBeingTraced":
                    self.links[e["DebugTransactionID"]].add(e["ServerTraceID"])
                if e["Type"] == "CommitAttachID":
                    self.links[k].add(e["To"])
                if e["Type"] == "CommitDebug":
                    location = e["Location"]
                    assert location not in self.points[k]
                    self.points[k][location] = int(Decimal(e["MonotonicTime"]) * 10**9)
                    if i:
                        self.host[k] = i
            if i:
                for line in (path / f"sync{i}").read_text().splitlines():
                    a, b, rc, _, file = line.split()
                    assert rc == "0" and int(a) <= int(b)
                    for kind in ("logqueue", "storage"):
                        if file.startswith("/data/" + kind + "-"):
                            self.sync[i, kind].append((int(a), int(b)))
        self.intervals = defaultdict(
            list, {key: union(spans) for key, spans in self.sync.items()}
        )
        self.children = set()

    def path(self, key):
        submitted, signal, done = self.samples[key]
        tx = self.only(self.only(key))
        batch = self.only(tx)
        t = self.points[tx]
        p = self.points[batch]
        prefix = "CommitProxyServer.commitBatch."
        times = [
            submitted,
            t["NativeAPI.commit.Before"],
            t["CommitProxyServer.batcher"],
            p[prefix + "Before"],
            p[prefix + "AfterResolution"],
            p[prefix + "AfterStoreCommits"],
            p[prefix + "AfterLogPush"],
            p[prefix + "AfterReportRawCommittedVersion"],
            t["NativeAPI.commit.After"],
            signal,
            done,
        ]
        parts = split(times)
        if parts is None:
            raise ValueError("clock or event order")
        phases = split(
            [
                times[3],
                p[prefix + "GettingCommitVersion"],
                p[prefix + "GotCommitVersion"],
                times[4],
            ]
        )
        if phases is None:
            raise ValueError("version order")
        logs = self.logs(batch)
        if len(logs) != 3 or len({self.host[k] for k in logs}) != 3:
            raise ValueError("incomplete log fanout")
        # Select by the latest observed After. No quorum assumption.
        k = max(
            logs, key=lambda k: (self.points[k]["TLog.tLogCommit.After"], self.host[k])
        )
        a = self.points[k]["TLog.tLogCommit.AfterTLogCommit"]
        b = self.points[k]["TLog.tLogCommit.After"]
        if not times[5] <= a <= b <= times[6]:
            raise ValueError("outside proxy push")
        i = self.host[k]
        self.children.update(logs)
        return dict(
            zip(
                [
                    "issue",
                    "send",
                    "batch",
                    "resolve",
                    "process",
                    "push",
                    "report",
                    "reply",
                    "notify",
                    "resume",
                ],
                parts,
            ),
            pending=signal - submitted,
            log=b - a,
            before_version=phases[0],
            version=phases[1],
            resolution=phases[2],
            queue=overlap(a, b, self.intervals[i, "logqueue"]),
            storage=overlap(a, b, self.intervals[i, "storage"]),
        )


def summary(values):
    x = sorted(values)
    return "/".join(
        f"{v / 1e6:.3f}"
        for v in (
            mean(x),
            x[math.ceil(0.95 * len(x)) - 1],
            x[math.ceil(0.99 * len(x)) - 1],
        )
    )


def vm(path, start, end):
    rows = [line.split() for line in (path / "vm").read_text().splitlines()]
    rows = [r for r in rows if start <= float(r[0]) <= end]
    delta = [int(b) - int(a) for a, b in zip(rows[0][2:10], rows[-1][2:10])]
    total = sum(delta)
    print(
        "VM busy%,iowait%,min available MiB,used MiB",
        round(100 * (1 - (delta[3] + delta[4]) / total), 1),
        round(100 * delta[4] / total, 1),
        min(int(r[13]) for r in rows) // 1024,
        int(rows[-1][-4]) // 1024,
    )


def report(path):
    arms, _ = parse(path / "client")
    trace = Trace()
    if (path / "xml1").exists():
        trace.load(path)
    print(path.name)
    for arm in arms:
        c = arm["stats"]["client"]
        f = arm["future"]["whole"]
        print(
            "stage",
            arm["start"],
            arm["end"],
            arm["n"],
            arm["rate"],
            c["N"],
            c["P95"],
            c["P99"],
            f["P95"],
            f["P99"],
            arm["future"]["pending"]["Mean"],
            arm["conflicts"],
            arm["retries"],
            arm["replays"],
            arm["errors"],
        )
        vm(path, arm["start"], arm["end"])
        if not trace.samples:
            continue
        paths = []
        dropped = defaultdict(int)
        for k, (a, _, b) in trace.samples.items():
            if arm["start"] <= a / 1e9 and b / 1e9 <= arm["end"]:
                try:
                    paths.append(trace.path(k))
                except (KeyError, ValueError) as e:
                    dropped[str(e)] += 1
        print("linked", len(paths), "excluded", dict(dropped))
        for field in paths[0]:
            print(field, summary(row[field] for row in paths))
        print(
            "push%",
            round(
                100 * sum(r["push"] for r in paths) / sum(r["pending"] for r in paths),
                1,
            ),
        )
        tail = sorted(paths, key=lambda row: row["pending"])[
            math.ceil(0.95 * len(paths)) - 1 :
        ]
        print(
            "pending tail means ms",
            len(tail),
            {
                field: round(mean(row[field] for row in tail) / 1e6, 3)
                for field in (
                    "pending",
                    "batch",
                    "resolve",
                    "push",
                    "log",
                    "queue",
                    "notify",
                )
            },
        )
        for concurrent in (False, True):
            group = [r["log"] for r in paths if bool(r["storage"]) == concurrent]
            if group:
                print("storage overlap", concurrent, len(group), summary(group))
        for kind in ("logqueue", "storage"):
            calls = [
                b - a
                for (i, name), spans in trace.sync.items()
                if kind == name
                for a, b in spans
                if arm["start"] <= a / 1e9 and b / 1e9 <= arm["end"]
            ]
            if calls:
                print(kind, "sync", len(calls), summary(calls))

    if trace.samples:
        for shift in (0, 500_000_000):
            groups = defaultdict(list)
            for k in trace.children:
                a = trace.points[k]["TLog.tLogCommit.AfterTLogCommit"]
                b = trace.points[k]["TLog.tLogCommit.After"]
                spans = trace.intervals[trace.host[k], "storage"]
                groups[active(a - shift, spans)].append(b - a)
            for exposed, durations in sorted(groups.items()):
                print("exposure", shift, exposed, len(durations), summary(durations))


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        report(Path(arg))
