"""Check the numeric README gates for one four-pair series at a time."""
import json
import sys

WORKLOADS = ("uniform", "shard", "hot", "batch")


def compare(rows, emit=lambda line: None):
    expected = [(name, i, arm) for name in WORKLOADS for i in range(1, 5)
                for arm in ("AB" if i % 2 else "BA")]
    if ([(r["Workload"], r["Pair"], r["Layout"]) for r in rows] != expected
            or len({r["Source"] for r in rows}) != len(expected)
            or len({(r["Workers"], r["Commands"]) for r in rows}) != 1):
        raise ValueError("incomplete, misordered or unmatched series")

    failed = []
    for r in rows:
        if r["Errors"] or r["Audit"] != "pass" or r["Success"] != r["Commands"]:
            failed.append(r["Source"])
    if failed:
        return failed

    for name in WORKLOADS:
        group = [r for r in rows if r["Workload"] == name]
        ranges = []
        for arm in "AB":
            subset = [r for r in group if r["Layout"] == arm]
            rates = [r["CommandsPerSecond"] for r in subset]
            ranges.append(max(rates) / min(rates))
            emit(f'{name} {arm} range {ranges[-1]-1:.2%}')
        for x, y in zip(group[::2], group[1::2]):
            a, b = sorted((x, y), key=lambda r: r["Layout"])
            label = f'{name} {a["Pair"]}'
            rate, p95, p99 = (b[k] / a[k] for k in ("CommandsPerSecond", "P95ms", "P99ms"))
            emit(f'{label} B/A rate {rate:.4f} p95 {p95:.4f} p99 {p99:.4f}')
            if p95 > 1.1 or p99 > 1.1:
                failed.append(label + " latency")
            if name == "shard":
                if rate < 1.15 or rate <= max(ranges):
                    failed.append(label + " throughput")
                # Matched success counts make the denominators equal.
                if b["Conflicts"] >= a["Conflicts"]:
                    failed.append(label + " conflicts")
    return failed


if __name__ == "__main__":
    for path in sys.argv[1:]:
        print(path)
        with open(path) as log:
            print("Failed numeric gates", compare([json.loads(line) for line in log], print))
