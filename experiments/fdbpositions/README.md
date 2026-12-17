# Shard position trial

See the [follow-up with shard ownership, exact lag and missing-row tests](OWNED.md).
See the [bounded delivery comparison and deletion tests](TRUST.md).

## Decision rule fixed before implementation

Keep A. B merits an App trial only if removing the shared shard counter
reduces conflicts per successful command and increases successful commands/s
by at least 15% on distinct streams in one shard in every paired run,
including reversed order. Require the gain to exceed the relative range
(max/min minus one) within either layout. Require zero errors, unresolved
results, duplicate effects and audit mismatches in every run. Reject a
p95 or p99 regression over 10% on any paired workload. Treat noisy,
incomplete or short runs as inconclusive. These are screening thresholds
for this experiment only. Adoption needs a separate agreed App service
budget including delivery and recovery, and a solution for sparse cursors,
wait membership, lag, migration and precommit callbacks.

Expect less benefit with uniform routing over 64 shards and little benefit
on one stream because its head still serializes. Four events per command
amortize the counter but require sibling ordering. Compare the same binary,
synchronous default FDB commits, ordinary head and outcome reads, identical
event bytes and full history writes, fresh empty namespaces, identical fixed
worker counts and command schedules. Hold replication, disk, CPU, client,
server and background work fixed. Alternate AB and BA at least twice each.
This is a closed-loop append microbenchmark. It cannot establish matched
arrival performance, cart throughput or a production bottleneck.

See [native results and reproduction](RESULTS.md) for the subsequent trials.

## Scope and results at preparation time

Based on [the design at 8b34b61](../../docs/FDB_DESIGN.md) and
[prior controls](../foundationdbcart/LOCAL_FINDINGS.md). Both layouts are
private models. A has yet to be compared with the separate implementation
in #29. No PostgreSQL, Store, cluster protocol or App changes.

From this directory, with the installed Go toolchain:

```sh
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local GOMAXPROCS=1
go test -p=1 -count=1 -v ./_trial
bash offline.sh list
```

Five synthetic tests passed. The offline list included the private FDB
driver. No Docker, database, load, native driver build or full repository
check ran. There are no latency or throughput results.

* A reserves one checked dense range per touched shard. B uses the ten
  commit bytes followed by a zero-based big-endian uint16 command ordinal.
  The codec accepts 65535 and rejects 65536. The planner separately caps
  atomic batches at 256 events. Stream versions stop at MaxInt64.
* One fixed-width random namespace per arm identifies its source and layout.
  Keys include the source, log keys also include the shard. History stores
  the envelope and position. The outcome under primary stream and command
  ID binds the add operation and ordered stream IDs (payload is constant).
  B stores one stamp and every version/ordinal pair so the last entry per
  shard gives its final position. A saves every version/sequence pair.
  Position sizes, mutation types and stamp retrieval are intrinsic differences.
* Tests cover interleaved shards, same-transaction siblings, sparse byte
  order, exclusive seek across gaps, foreign source/shard, stale heads,
  duplicate mismatch, lost response after later writes and dense overflow.
  A synthetic read-set check discards the entire losing batch on conflict.
  Only A conflicts on distinct streams sharing a shard in this model.
  This checks planned dependencies and atomic staging. Actual resolver
  conflicts, crash safety and commit_unknown_result injection remain open.
  Seek checks key bounds only. No tail lookup, wait or delivery service.

## Later native trial

Only after the separate measurement window and explicit authorization.
Use an isolated disposable local FDB 7.4.8 instance and the cached
urdr-fdb748 environment with matching native client, Go 1.27.5 and
the read-only module cache containing binding 3ce230b69616. Use only
internal or disabled networking, no pulls, and an exclusive trial
directory mounted at .local for writable output. Keep at least 12 GiB
free, monitor disk and memory pressure throughout, stop on pressure and
remove only this trial's resources afterwards. The script reuses the
root module via private copies and overlays only the driver. It performs
no cluster provisioning or cleanup. From experiments/fdbpositions:

```sh
export GOMAXPROCS=2
bash offline.sh build
.local/positions -cluster /path/to/disposable/fdb.cluster \
  -commands 2048 -workers 16 -pairs 4 > .local/results.jsonl
```

The binary needs a reachable cluster file inside the isolated environment.
It retains all rows for inspection. Use fresh disposable storage for a new
series. Record the host, replication, sync policy, competing work, available
space and placement with the output. Namespace age starts at zero in each
arm. Caches, accumulated cluster data and disk activity may drift across
arms. The first arm may include connection setup. Repeat on a fresh instance
if this affects conclusions.

Each pair runs AB or BA on the same ordered inputs with dynamic worker
assignment. Uniform uses unique decimal cart IDs round-robin across 64
FNV-1a shards. Shard uses unique IDs in shard zero. Hot reuses one ID.
Batch repeats the uniform schedule with four events per command. Each
event carries 128 zero bytes and four uint64 fields. Reads of the head,
outcome and A counter start together. The planner takes the current head
as the base on each attempt. Ordinary FDB read conflicts protect it.
There is no external App decision, history fold or expected-version RPC.
Both arms wait for commit. B obtains the stamp afterwards. On retry the
same ID finds the original outcome before staging writes. The driver uses
FDB OnError with a 15 s transaction timeout and 100 retry limit.

Bounds are 64–24576 commands per arm in multiples of 64, 1–64 workers,
1–8 pairs per workload. JSON lines report wall time through worker drain,
successful commands/s, nearest-rank p95/p99 in ms over successful commands
including retries, errors, 1020 conflicts, 1021 unknown results, total
retries and replayed replies. Conflict counts have no key attribution.
There is no arrival scheduler or drop metric. A failed arm stops the series.

Outside timing, resubmit the first command and require identical replayed
positions. Scan the quiescent namespace in 256-row pages. Match all outcomes,
log payloads, history pointers, heads and A counters against replies.
Check duplicate commands and positions, stream order, dense continuity,
sparse ordinals and extra or missing keys. Audit failures include duplicate
effects. The checker shares the trial codecs and assumes no concurrent
writers during pagination. It cannot prove independent wire compatibility,
SQL delivery, recovery, isolation or scaling. A shared cluster failure
can stop every shard. Adding processes leaves the mapping unchanged.
Changing shard count or source needs a fenced migration preserving old
identities. Never compare stamps across clusters.
