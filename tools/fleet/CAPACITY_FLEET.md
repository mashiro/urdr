# Seven-host ascent with EC2 Fleet and Systems Manager

Follow [shared setup, permissions, offline verification and recovery](README.md).
Run from the repository root. Use a cached Linux amd64 golang:1.27.5
Docker image and a populated Go module cache including
github.com/apple/foundationdb/bindings/go@v0.0.0-20261117083047-9aaa93799b2b.
Set FDB_AMD to the absolute directory of the two [FoundationDB 8.0.1 assets](https://github.com/apple/foundationdb/releases/tag/8.0.1)
`foundationdb-clients_8.0.1-1_amd64.deb` and `fdbserver.x86_64`. The offline container
checks the driver tests and builds the gateway and driver after the
host verifies the checksums. The build writes gateway and systemtest
to `bin/fleet-linux/` alongside the agent. The generator bundle includes
[capacity.js](../../tests/load/capacity.js).

## Comparing runs

Use the same [8.0.1 release pins](fdb-release.sh) for the server and
C client on every host and the matching Go binding above with API 740.
Record the urdr commit, binding revision, asset hashes, architecture,
machine types, topology, storage settings, load windows and telemetry
settings with each run. Rerun the baseline and candidate under matched
conditions. Keep previous measurements as historical observations.
Local arm64 tests verify correctness and cannot establish Fleet throughput.

## Command and delivery paths

Both service hosts run the [generated AddItem command](capacity/main.go)
with the public [layout 17 client](../../docs/FOUNDATIONDB.md). The
writer forwards each request to rank 3 for even shards and 4 for odd
shards. Both enforce their slot. One shard can dominate its service.
The two services share one database. Losing a service stops writes to
its slot. Scaling out requires changing the routing and admission rules
together. Stop writers before changing the mapping. Keep the 64 shards
fixed or provision a new domain and migrate offline.

Each request targets a fresh cart with a stable command ID. The pure
decision opts into ExecuteSpeculative. The client groups up to eight
distinct streams. The subscriber uses ObserveBatch with four workers
and stores one SQL receipt per position before acknowledging. The
driver seeds 65,536 carts through the same binding and checks durable
progress before measuring. It samples head, log and outcome ownership
and verifies the log against stream directories at the end. Use a fresh
database. See [historical trials](../../docs/FDB_HISTORY.md) for the
retired dense layouts and the independent two-shop workload.

```sh
bin/fleet-lock bin/fleet build --scenario fdb
# Only after cloud reads are authorized, with LOAD_POOLS set
bin/fleet regions --scenario fdb
bin/fleet plan --scenario fdb
# Only with spending approval and one recorded LOAD_RUN
bin/fleet-lock bin/fleet launch --scenario fdb
```

One instant Fleet requests seven c7i.xlarge Spot hosts with minimum
capacity seven, one type and one AZ. A single subnet with seven free
IPv4 addresses suffices. Multiple eligible AZs are preferred.

## Operation and evidence

Sorted EC2 IDs in nodes.json give ranks 0–2 FDB, 3–4 cart services, 5 writer,
subscriber, PostgreSQL and audit, 6 k6 and otelop. All seven
must be running Spot instances in the selected pool with distinct IPv4
addresses. Every agent must be online and every install must succeed
before any workload start. Commands and errors are recorded by rank.
The controller uses individual AWS-RunShellScript commands and transient
systemd services. Losing a peer does not prevent targeting survivors.

All seven collectors export host metrics. The same driver and seed run
512, 640, 768, 896, 1024 and 1280 continuously. About once a minute
a separate reader saves cumulative progress-RATE directories through a
complete DRAIN without opening the live DB. If the driver is lost, the
root report keeps the longest completed prefix from this run. Checkpoints
cannot confirm placement or the final audit. Read results.json for SQL/ACK
audit, placement, and per-window pass flags. An unconfirmed rank invalidates
the comparison. A monitor failure alone cannot establish a Spot interruption.
Inspect errors.log, diagnostic-RANK and commands-RANK.log.

Six complete windows and a closed database alone cannot confirm the run.
After the final DRAIN, require a settled ACK sample before the SQL receipt
and unit totals, a matching DURABLE record, another settled ACK sample
and driver success. Both samples must show the same committed and
acknowledged count with zero backlog. A progress sample taken during
a stage cannot replace either sample. The Fleet fixture checks missing
ACK samples, nonzero backlog, missing SQL totals, wrong units, missing
DURABLE, lost receipts and missing driver success. Each fails the run
even when the original was recovered. A missing driver success without
explicit audit failure leaves the audit unconfirmed.

After drain, the receiver must flush, stop and leave no WAL. A SHA-256
from SSM must match the downloaded original. A partial drain can leave
a file with the .unconfirmed suffix for diagnosis, including when k6
was interrupted but otelop closed cleanly. Require otelop-0/done, the original
otelop.duckdb, successful audit, placement and telemetry.json before
interpreting results. After cleanup the read-only query checks each
window for seven hosts, both gateways, writer spans and k6 requests.
Recheck locally with `bin/fleet inspect "$RUN_DIR"`.
These checks establish signal presence, not gap-free telemetry. Loss
of the receiver or controller can lose the original. One ascent cannot
establish repeatability.
