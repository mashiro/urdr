# FoundationDB cart on AWS Spot

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).

## Layout and protocol

Ranks 0, 1 and 2 host otelop, k6 and one PostgreSQL 19 subscriber
respectively. SQL listens only on a Unix socket. Apps 3 and 4 always
receive traffic. With two gateways they use ranks 9 and 10 respectively,
with one they both use 9. The subscriber always uses 9. Ranks 5–7
coordinate and run FoundationDB 7.4.8 double SSD. Rank 8 joins at initial
configuration in four-host runs. Each has a distinct machine ID, volume
and fresh data directory per start. The launcher checks placement after
warm-up and before each measured stage. The two unused roles in the
different controls remain provisioned and monitored.

Each start resets all application processes and SQL tables, warms at
128 VUs for 40 seconds, then runs five 60-second stages at
128, 256, 32, 256 and 128 VUs, in that order. See spot.schedule. The unmodified
cart.js runs with command IDs, ten adds per cart and both queries per add.
The audit checks unique receipts, progress, units and per-SKU totals after
drain. A response does not wait for SQL. Delivery may repeat after a crash.
No failure injection or cross-AZ test is part of this run.

series.jsonl records k6 output, cumulative counters, samples and audits.
Numbered status files contain FDB placement and QoS. paired_report.py
reads these and the checkpointed otelop database, writes windows.json,
metrics.csv and spans.csv outside the checkout and prints Markdown.
