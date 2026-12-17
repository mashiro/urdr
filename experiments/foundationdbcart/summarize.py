"""Turn successful cold-start repetitions into paired metrics."""

import ast
import re
import statistics
from pathlib import Path


def summarize(path):
    run = path.read_text().split("load 32,128 60s cart ")[1]
    start = float(run.splitlines()[0])
    stats = ast.literal_eval(re.search(r"^audit (.*) progress", run, re.MULTILINE)[1])
    audit = re.search(
        r"^(\d+)\|(\d+)\|(\d+)\|([.\d]+)\|([.\d]+)\|0$", run, re.MULTILINE
    )
    assert audit and int(audit[1]) == stats["events"] and audit[2] == audit[3]
    samples = re.findall(r"^sample (\S+) (\{.*?\}) (.*)$", run, re.MULTILINE)
    for vu, delay in [(32, 0), (128, 65)]:
        ops = re.findall(
            rf"^{vu}\s+(\w+)\s+([.\d]+)\s+\S+\s+([.\d]+)ms\s+([.\d]+)ms\s+(\d+)$",
            run,
            re.MULTILINE,
        )
        assert len(ops) == 4 and not sum(int(op[4]) for op in ops)
        rates = {op[0]: op[1:4] for op in ops}
        cpu = []
        for t, m, line in samples:
            if delay <= float(t) - start < delay + 60:
                values = re.findall(r"uf[0-9a-f]{8}(\w+)=([.\d]+)%", line)
                row = {name: float(pct) for name, pct in values}
                cpu.append(
                    [
                        row["app"],
                        row["storage"],
                        row["pg"],
                        sum(n for k, n in row.items() if k.startswith("db")),
                    ]
                )
        print(
            "|",
            path.stem,
            "|",
            vu,
            "|",
            " / ".join(rates["AddItem"]),
            "|",
            " / ".join(rates["GetCart"][1:]),
            "|",
            " / ".join(rates["GetTotals"][1:]),
            "|",
            " / ".join(f"{statistics.mean(col):.0f}" for col in zip(*cpu)),
            "|",
        )
    return [
        path.stem,
        audit[1],
        audit[2],
        f"{float(audit[4]):.1f}",
        f"{float(audit[5]):.1f}",
        stats["retries"],
    ]


print(
    "| Nodes-run | VUs | Add/s / p95 / p99 | GetCart p95 / p99 | GetTotals p95 / p99 | CPU % App / gateway / SQL / FDB sum |"
)
print("|---|---:|---|---|---|---|")
rows = [
    summarize(path)
    for path in sorted(Path("raw").glob("?-?.log"))
    if "status" in path.read_text() and path.read_text().count("audit {") == 2
]
print("\n| Nodes-run | Events | Units | Delivery p95 | p99 | Transaction retries |")
print("|---|---:|---:|---:|---:|---:|")
for row in rows:
    print("| " + " | ".join(map(str, row)) + " |")
