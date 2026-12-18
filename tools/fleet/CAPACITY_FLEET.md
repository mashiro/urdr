# Seven-host ascent with EC2 Fleet and Systems Manager

Follow [shared setup, permissions, offline verification and recovery](README.md).
Run from the repository root. Use a cached Linux amd64 golang:1.27.5
Docker image and a populated Go module cache including
github.com/apple/foundationdb/bindings/go@v0.0.0-20260924201714-3ce230b69616.
Set FDB_AMD to the absolute directory of the two [FoundationDB 7.4.8 assets](https://github.com/apple/foundationdb/releases/tag/7.4.8)
named in [capacity-build.sh](capacity-build.sh). The offline container
checks the driver tests and builds the gateway and driver after the
host verifies the checksums. The build writes gateway and systemtest
to `bin/fleet-linux/` alongside the agent. The generator bundle includes
[capacity.js](../../tests/load/capacity.js). See the [experiment index](../../experiments/README.md)
for the separate replicated pair and public client paths.

The default uses layout 1. For the experimental [stream-local keys and
local write measurements](../../experiments/foundationdbcart/DENSE.md#local-write-cost-of-layout-3), set
`FDB_STREAM_KEYS=1` on the host for both build and launch. Launch rebuilds
the binaries. The build applies the same `streamkeys` tag to the Gateway
and the driver. Use a fresh database. The formats cannot be mixed.
The alternative reduced local write volume but regressed p99 in matched
runs. Its effect on EBS has not been measured.

The writer sends two RPCs for a fresh AddItem to the Gateway selected
by the existing 64-shard cart hash. LookupDecision reads the outcome
and head together. On a miss it supplies the first history page, which
is empty for a new cart. CommitDecision checks the version and records
the decision. Rank 3 accepts
even shards (`-write-slot 0`) and rank 4 accepts odd shards
(`-write-slot 1`). Each Gateway rejects commits for the other slot.
The subscriber continues to rotate RPCs across both Gateways.

Each shard has one FIFO drainer. It commits up to eight distinct queued
carts together without waiting to fill a batch. A hot shard can queue
64 requests before admission fails. Other shards can commit in parallel.
The counter remains a transactional read and write. Positions, replay,
ACKs and the final audit use the same durable format as before.

Run exactly one live Gateway per slot. This fixed assignment has no
automatic takeover. Losing a Gateway blocks writes to its half until
recovery. Stop the old writer and Gateways before changing the mapping.
More slots would require changing both the writer and admission rule.
No stored data needs to move while the shard hash and count stay fixed.
Overlapping owners or external writers can still cause FDB retries.

On sampled CommitDecision server spans, `fdb.queued` marks admission
and each `fdb.attempt` starts a transaction callback. `fdb.reads_done`
marks completion of the normal reads and `fdb.staged` marks the end of
staging for the entire batch. Multiple RPCs can share one attempt.
On success, time from staging to `fdb.return` includes commit and client
overhead. Another
attempt instead includes retry handling and possible backoff. A callback
finding an existing outcome emits `fdb.replay`. Interpret these events
with the RPC status. They cannot identify individual FDB error codes or
separate network time from durable commit time.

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

Sorted EC2 IDs in nodes.json give ranks 0–2 FDB, 3–4 Gateway, 5 App,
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
