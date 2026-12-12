# Distributed event-sourced applications

PostgreSQL supports source-scoped positions, named remote commands, durable
placement and automatic expansion for dedicated single-stream partitions. The
[cell load tests](#cell-load-tests) compare local configurations.

## Product contract

An application defines typed commands, events, and business transitions.
urdr owns durable execution, delivery, retries, routing, and operational progress.
A single database is the default local deployment. Independent databases and
application processes provide additional capacity and separate failure domains.
No throughput or availability claim follows from the topology alone.

A **cell** is an independently operated application/database deployment. A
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
4. Start with one local PostgreSQL deployment. Configure additional cell endpoints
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
consistent assignments. urdr permanently retires the former guard for a
moved key. A later move must choose a fresh destination. The number of
former owners therefore orders the route versions. Each service address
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
