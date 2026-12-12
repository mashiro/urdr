# Distributed event-sourced applications

Status: PostgreSQL is the standard backend. Source-scoped positions, named remote
commands and immutable initial partition placement are implemented. Migration, authoritative write fencing, aggregated
cross-cell operations, and capacity beyond the measured local setup remain future
work. Local experiments have not established increasing throughput with cell count.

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

The implemented directory persists one immutable owner per domain/partition key.
Hashing chooses a candidate only for a previously unassigned key. Adding cells
does not move existing keys. Routers cache up to 4096 assignments; a cache miss
requires the directory. Removing an owner from configuration produces an error.
There is no versioned map or authoritative destination write fencing yet: clients
must use the router, and operators must not modify persisted assignments. The
directory is a shared dependency for new keys and cache misses. Per-destination
bounded queues and circuit breakers remain future work; a remote outage can block
other events on the same source reactor shard.

Moving existing data requires a persisted migration state machine: prepare,
copy, catch up, fence source writes, cut over ownership, verify, and retire the
old copy. Outcomes, timers, pending deliveries, application read models, and cursors are part of
migration, not just events. Initial support may require a bounded write pause;
zero-downtime migration is not implied. Until this exists, only explicit static
placement of new partitions is supported and advertised.

Read-your-writes is scoped to the command's source. Cross-domain read models are
asynchronous; callers wait for explicitly named causal progress where necessary.
Global lists and search use dedicated read models rather than mandatory fan-out
queries to every cell. Global uniqueness requires an explicit owning domain.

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
4. Initial `routing.Bind` and durable placement are implemented; generated partition
   annotations and authoritative write fencing remain future work. Test stale
   maps and cross-cell atomic command rejection. Expose queue/ownership state in
   admin and telemetry before claiming operational completeness.
5. Implement and crash-test partition migration before advertising automatic
   expansion for existing data.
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
