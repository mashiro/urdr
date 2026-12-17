"""Subtract the counters at the ends of the CPU sampling window."""

import collections
import json
import sys
from pathlib import Path


def summarize(folder, role):
    totals = collections.defaultdict(collections.Counter)
    alloc = objects = 0
    for path in folder.glob(role + "*.start"):
        for sign, ext in ((-1, ".start"), (1, ".end")):
            _, a, m, values = json.loads(path.with_suffix(ext).read_text())
            alloc += a * sign
            objects += m * sign
            for k, v in values.items():
                totals[k.split("/")[-1]].update({f: sign * n for f, n in v.items()})
    print(role, alloc, objects)
    for k, v in sorted(totals.items()):
        n = v["Calls"]
        if n:
            print(
                k, n, round(v["Nanoseconds"] / n / 1e6, 3), v["In"], v["Out"], v["Gzip"]
            )


if __name__ == "__main__":
    for role in ["api", "storage", "subscriber"]:
        summarize(Path(sys.argv[1]), role)
