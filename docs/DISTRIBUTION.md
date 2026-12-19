# Distributed event-sourced applications

PostgreSQL supports source-scoped positions, named remote commands, durable
placement and automatic expansion for dedicated single-stream partitions. The
[cluster load tests](#storage-cluster-load-tests) hold App count constant.
The [cell load tests](#cell-load-tests) add an App per database.

## Product contract

An application defines typed commands, events, and business transitions.
urdr owns durable execution, delivery, retries, routing, and operational progress.
A single database is the default local deployment. Independent databases and
application processes provide additional capacity and separate failure domains.
No throughput or availability claim follows from the topology alone.

A **cell** is an independently operated database with its own workers.
Direct storage clusters share App processes across cells. Service cells
also have independent application endpoints. A
**partition key** identifies data that must remain together within a domain.
Logical log shards inside a database are not cells. Domains (orders, inventory,
payments) describe business ownership; each domain can have multiple cells.

Commands commit atomically inside one cell. NewCommand2 and
Unique have that same boundary. Cross-cell commands must fail before writes if
an atomic operation spans cells; they must never silently become partial writes.
Cross-cell business processes use explicit events and compensating commands.

## Application experience

1. Define commands, events, query contracts, and partition keys in proto.
2. Write deterministic state transitions and typed observers in Go.
3. Define an order process: request reservation, request payment, confirm order;
   on rejection, release reservation or refund payment as appropriate.
4. Start with one local PostgreSQL deployment. Configure additional event databases
   without replacing business handlers with database-routing code.
5. Inspect pending deliveries, attempts, business rejections, compensation, and
   progress through the existing admin API, CLI, console, and OpenTelemetry.

A business rejection is an event/state transition, not an infinitely retried
infrastructure error. Compensation is a business command, not a rollback of
history. A timeout is an unknown outcome until resolved: a late successful charge
must be reconciled and refunded when the order is already canceled.

## Storage and delivery guarantees

- PostgreSQL transactions remain authoritative within a cell. Events, outcomes,
  and unique claims commit together. Persisted events trigger outgoing work; each
  remote request carries a command identity of its event, and its destination binds
  the identity to the request's payload. A reactor records a request, and its
  response, when its reaction does not finish. Retrying after a lost response reuses
  the same command identity and returns the original outcome; a retry with another
  payload fails.
- Delivery is at least once. Destination deduplication and result recording commit
  atomically with domain changes. Acknowledgement follows destination commit.
- Source identity and command identity are stable across retries, process restarts,
  and placement changes. Cell-local `(shard, seq)` alone is not a global identity.
- Event identity includes the logical source namespace and natural stream identity;
  physical placement is separate. A token/cursor names its source and rejects use
  against another source rather than accidentally satisfying a local sequence.
- Effects use explicit stable names rather than handler call ordinals. Separate
  reactors and different source databases cannot accidentally deduplicate each
  other's effects. Reusing an identity with a different payload is an error.
- Retry retention must cover the supported replay and outage window. Expiry cannot
  silently convert an old payment retry into a new charge.
- External payment providers must honor idempotency or support reconciliation.
  urdr cannot atomically commit a database transaction with an arbitrary HTTP API.

## Independent storage service

The [cluster server](CLUSTER_SERVER.md) uses the direct routing machinery
below inside a separately deployed process. With S servers and C live
members this requires S × C sets of pools and placement workers. App
replicas only maintain HTTP connections to the logical endpoint and their
own read models. The directory also stores subscription progress and
sealed logs from retired members. Its throughput and disk space constrain
delivery and retirement. No consensus replication or automatic failover
is implied. The [Docker acceptance test](../tests/cluster/run.py) exercises
real process and network boundaries.

## Direct database routing

[Storage clusters](API.md#storage-clusters) reuse bucket placement and
handoffs with independent App and database counts. Each App has one
registration set and one state cache keyed by logical stream. It runs
separate engines for source-local heads, progress, notifications and
workers. Database membership carries no service endpoint. Process-local
pool configuration maps durable names to stores and never goes through
the directory.

- [DeCandia et al., Dynamo §6.2, strategy 3](https://15799.courses.cs.cmu.edu/fall2013/static/papers/amazon-dynamo-sosp2007.pdf#page=12)
  separates fixed partitions from placement. A local hash handles the
  first write to a new key even while the directory is down. urdr keeps
  one active owner and has no quorum replication.
- [Adya et al., Slicer §§4.3–4.5](https://www.usenix.org/system/files/conference/osdi16/osdi16-adya.pdf#page=10)
  separates assignment from serving. A background reader per database
  polls the durable route revision and reloads a changed map, merging
  by hop count. This also works when another process acknowledged the
  update. A stale hint can cause a temporary failure. PostgreSQL guards
  authorize reads and fence writes, including decisions without events.
- [Lee et al., RIFL §3](https://web.eecs.umich.edu/~manosk/assets/papers/rifl.pdf#page=3)
  ties completion records to the data that retries locate. urdr copies
  accepted and rejected outcomes with the stream, preserving the source
  of the original token. Observers retain at-least-once delivery. A
  destination must commit receipts with its own effects.

A domain with A App processes and C databases needs A × C pool and worker
sets. The directory, App CPU, connection limits, storage host and a shared
read model can each constrain growth. Each single-stream query, command
or token wait contacts at most one event database. Membership
changes, diagnostics and replay have different costs. No member removal
or automatic failover is provided. The limits on hot keys, handoffs and
directory staging below apply to both bucket modes.

The PostgreSQL tests exercise adoption of an existing cart, expansion
under two independent App registrations, concurrent duplicate commands,
rejected payload changes, stale owners, and a closed directory and owner
pool. They interrupt both observer forms with matching local positions
on two logs and restart offline to verify durable progress, redelivery
and writes to a new key.

## Routing, growth, and failure isolation

[Self-registering cells](API.md#starting-a-self-registering-cell) partition
the entire key space up front, following the fixed partition approach in
[Dynamo, section 6.2, strategy 3](https://15799.courses.cs.cmu.edu/fall2013/static/papers/amazon-dynamo-sosp2007.pdf#page=12).
urdr uses one fenced writer per bucket. The bucket number is the first
16 bits of SHA-256 of the UTF-8 stream ID, big endian, modulo the bucket
count. The local database uses one function for routing, fencing and
indexed enumeration. Adding streams never publishes routes.

For B buckets and C cells the directory stores B assignments and each
cell stores B routes and C peer addresses. Each cutover enqueues one
update per cell, coalesced by bucket. Local indexes grow with local data.
More buckets allow finer redistribution but increase bootstrap and
handoff work, including transfers of empty buckets. A transfer collects
the bucket's stream IDs in memory and stages its history and outcomes in
the directory. A large bucket can delay the entire batch. Directory
availability, write capacity and temporary storage still limit expansion.

For domains with an explicit store map, reopening
`OpenPartitions` with new cells schedules redistribution in the directory.
Routers with the full set of cells share a per-domain PostgreSQL lease to
reduce duplicate planning. The handoff protocol protects each key even if
a lease expires. A worker can resume after a process exits. Explicit maps require a configuration
update on each router. Neither mode migrates keys based on request rates.
Explicit-map routers cache up to 4096 assignments and validate cache hits on
the owner. Cache misses, stale routes, new keys and handoffs depend on the
directory. A failed owner makes its keys unavailable. A remote outage can
also block other events on the same reactor shard.

[Partition moves](OPERATIONS.md#moving-streams-between-cells) require a
dedicated stream type. Each handoff pauses a bucket in discovery mode or
one stream with an explicit map. PostgreSQL fences stale writes. Original
logs, workers and checkpoints stay in place. A busy stream still has a single
writer at a time. Move independent work off a hot cell or increase its
resources. Only explicit maps support moving a specific stream manually.

Read-your-writes is scoped to the command's source. Cross-domain read models are
asynchronous; callers wait for explicitly named causal progress where necessary.
Global lists and search use dedicated read models rather than mandatory fan-out
queries to every cell. Global uniqueness requires an explicit owning domain.

## Routing during failures

[Adya et al., Slicer, sections 4.3–4.5](https://files.usenix.org/s3fs-public/cdn/osdi16-adya.pdf)
separates forwarding from assignment decisions and checks serving authority
at the destination. urdr applies this separation by persisting routing hints
per cell and retaining a local ownership guard. Slicer uses leases for
consistent assignments. Explicit per-key partitions (`Partitions`) permanently
retire the former guard for a moved key so a later move must choose a fresh
destination. Bucketed cells (`JoinCell` / `OpenCluster` / `urdr server`) track
per-bucket hop counts in `urdr_meta` so a retired bucket can return to a former
member under a strictly higher hop generation (for example, when retiring another
member). In both cases, the hop count orders route versions. Each service address
has its own increasing version. Repeated or reordered updates cannot roll
either value back.

[Burrows, Chubby, section 2.4](https://research.google.com/archive/chubby-osdi06.pdf)
describes checking a sequencer at the server to reject delayed operations.
Here each write takes a shared lock on an active guard through commit.
The mover must take a conflicting lock and retire the source before the
new owner can become active. A stale route cannot authorize a write. This
argument depends on keeping each database's committed ownership history.

[Das et al., SWIM](https://www.cs.cornell.edu/projects/spinglass/public_pdfs/SWIM.pdf)
separates membership dissemination from failure detection and discusses
false suspicions. urdr uses PostgreSQL notifications and durable updates.
A heartbeat only affects which replicas a cutover waits for. An isolated
member may still serve existing and new keys in its active buckets.

The outage tests cover a cold route after a simultaneous directory and
third-cell failure, a PostgreSQL connection blackout with an offline YAML
restart, delayed acknowledgements, expired membership and stale writers.
See [operational limits](OPERATIONS.md#directory-outages) for in-flight
changes. These tests establish behavior under the described faults only.

## Storage cluster load tests

`mise run load-cluster` uses the cart workload below with **one App, one
Connect endpoint, 32 closed-loop clients and one shared SKU index** at
every database count. Each request goes to that same endpoint. The
handler uses the generated command binding and the App resolves the
stream locally. The index and directory each have a separate PostgreSQL
container with 1 CPU and 512 MiB. The host runs the App, workers and
clients outside those quotas. Each event database has a pool of up to
32 connections. Both series share the four-database point. Database
CPU and memory in the fixed-total series sum to 2 CPUs and 1536 MiB.

Each configuration starts fresh and waits for bucket handoff before a
five-second warm-up and two twenty-second measurements. Throughput,
latency, conflict, backlog and receipt checks follow the definitions below.
The test measures writes to distinct streams in a settled cluster. See
`TestClusterExpansion` for live growth with data and two Apps.

### Fixed App sample

The following run used a shared Docker Desktop host with 8 virtual CPUs
and about 8 GB of memory. Rows are in execution order. Values separated
by a slash show the two measured rounds. An earlier development run
overlapped other tests, so we repeated the series without running other
repository checks alongside it.

| Event DBs | CPU per DB | MiB per DB | Writes/s | p95 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.5 | 384 | 816.2 / 805.0 | 102.4 / 104.0 | 159.4 / 163.9 |
| 2 | 0.5 | 384 | 1149.1 / 923.8 | 93.7 / 108.7 | 151.9 / 185.3 |
| 4 | 0.5 | 384 | 1301.0 / 1232.8 | 88.5 / 93.1 | 191.3 / 173.7 |
| 2 | 1 | 768 | 1326.0 / 2045.9 | 69.6 / 45.6 | 117.3 / 76.3 |
| 1 | 2 | 1536 | 2851.3 / 1995.7 | 25.4 / 36.7 | 37.3 / 60.7 |

The ten measured rounds completed 289,389 commands with zero client
errors and zero reported serialization failures or deadlocks. At the
round boundaries the largest backlog was seven events and the maximum
lag was 136.4 ms. Every final receipt and quantity check passed.

With fixed resources per database, four databases delivered about
1.5–1.6 times the throughput of one, with higher p99. At fixed total
resources, a single 2 CPU database surpassed four half-CPU databases
in both rounds. The variation between rounds and shared host limit
what this says about other deployments.

## Cell load tests

Run `mise run load-cells` on an otherwise idle host with Docker Compose.
The task creates fresh PostgreSQL containers for each configuration and
deletes them and their volumes afterwards. It uses the repository's pinned
image and leaves PostgreSQL durability settings enabled. Each cell shares
its CPU and memory budget between its event and reporting databases.
The directory runs separately with 1 CPU and 512 MiB throughout. CPU
quotas use a 10 ms period. The Go clients, routers, handlers and workers
share one host process outside those quotas.

- For growth, give each cell 0.5 CPU, 384 MiB and eight concurrent clients.
- For a fixed total, divide 2 CPUs and 1536 MiB across the cells and keep
  32 clients. Both series share the four-cell measurement.

Each client sends one command at a time through its assigned entry cell.
Every command resolves a fresh cart ID with `routing.Discover` and calls
`AddItem` over loopback Connect with a unique command ID. The handler
accepts the first addition on an empty stream. The client checks version
one and a nonempty token. The SKU observer runs concurrently. After the
run, the test drains every observer and compares total quantities and
receipt counts with the number of successful commands.

Round zero warms up the system for five seconds. Rounds one and two each
run for twenty seconds after redistribution finishes. Throughput counts
successful commands over elapsed time including the final in-flight calls.
p95 and p99 include routing and the RPC. The client never retries.
`conflicts` counts event database serialization failures and deadlocks,
including those handled internally. `behind` and `lag` are the total
backlog and maximum reactor lag sampled after each round. They do not
capture peaks during a round.

This workload measures fresh writes after expansion. It does not measure
hot streams, the cost of moving existing data, cross-host latency, failure
isolation or a production capacity limit.

### Local sample

One run on a shared Docker Desktop host (8 virtual CPUs, about 8 GB) gave
the results below. Values separated by a slash are successive rounds.
Cells ran in table order. The four-cell row belongs to both comparisons.

| Cells | CPU per cell | MiB per cell | Clients | Writes/s | p95 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0.5 | 384 | 8 | 327.0 / 566.4 | 61.9 / 40.4 | 92.8 / 64.6 |
| 2 | 0.5 | 384 | 16 | 493.4 / 592.1 | 90.1 / 75.2 | 199.5 / 124.3 |
| 4 | 0.5 | 384 | 32 | 1327.5 / 1203.8 | 71.8 / 74.5 | 115.3 / 116.1 |
| 2 | 1 | 768 | 32 | 1077.3 / 781.1 | 84.5 / 112.1 | 161.7 / 197.5 |
| 1 | 2 | 1536 | 32 | 681.4 / 1233.4 | 136.9 / 59.7 | 362.6 / 99.8 |

The ten measured rounds completed 166,158 commands with zero client errors
and zero reported serialization failures or deadlocks. At round boundaries
the largest backlog was 31 events and the largest reported lag was 315 ms.
All final receipt and quantity checks passed. Other workloads were active
on this host. The wide variation between rounds, particularly for a single
2 CPU cell, precludes a reliable ranking at fixed total resources.

## Implementation order and acceptance

1. Restore PostgreSQL as the standard adapter with the complete store contract,
   generated starter, admin tools, Docker lifecycle, and all existing tests.
   Preserve sharded contiguous logs and durable reactor checkpoints.
2. Introduce source-scoped identities and tokens, explicit named command effects,
   typed remote command execution, and deterministic tests for lost responses,
   concurrent duplicates, and rejected commands.
3. Remote command integration tests cover independent databases, lost replies,
   timeouts after commit, process restarts, business rejections, and changed payloads.
   Application-specific compensation remains explicit domain logic.
4. Typed routing and durable placement are implemented. Generated partition
   annotations and cross-cell queue and ownership dashboards remain future work.
5. PostgreSQL tests cover stale routes, interrupted commits and process exit
   during handoff. General multi-stream migration remains outside this protocol.
6. Compare one, two, and four independent cells with equal per-cell resources and
   offered concurrency scaled accordingly; also report a fixed-total-resource
   comparison separately. Check correctness, p95/p99, queue age, retries, and
   isolation under one failed cell. Local results do not prove Amazon-scale capacity.

Each stage uses Red/Green behavioral tests and the repository's full check. Keep
implementation status explicit; do not describe this plan as shipped features.


## Read-model placement

Applications choose storage for their asynchronous indexes. Their
read models may use a different PostgreSQL database, Redis, or a search engine
through application handlers registered with `Observe` or through subscribers.
Each cell delivers independently. A shared read model must distinguish
sources, even when shard and sequence numbers coincide. Replay each source
separately. A hot key still runs on its owning shard. A failed handler
delays that shard, and a shared destination can bottleneck many cells. They are asynchronous and require idempotent
updates and durable source checkpoints. When adding capacity, migrate
receipts with the index or replay retained events into a new target,
catch it up and switch reads. A token waits on one source only.
