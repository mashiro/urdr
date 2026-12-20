# FoundationDB domains and shards

Build with `go build -tags=fdb`, cgo enabled and FoundationDB 8.0.1
C headers and client library installed. Use the matching server and
[Go binding](https://github.com/apple/foundationdb/tree/8.0.1/bindings/go)
pinned in go.mod. Ordinary builds and PostgreSQL Apps need none of these.

The adapter selects API version 740. Run the [native tests](../proofs/foundationdb/README.md)
with the matching server and client.

## Embedded store

Use `OpenStore` for the same application and worker engine as an embedded
PostgreSQL store. A single App connects directly to the database. Start
additional Apps with the same cluster file, domain, source, shard count
and reactor registrations. Set the shard count between 1 and 256.

```go
db, err := foundationdb.OpenStore(clusterFile, "orders", "orders-a", 64)
if err != nil {
    return err
}
app := urdr.New(db)
// Register stream types, commands and workers here.
if err := app.Migrate(ctx); err != nil {
    return err
}
app.Run(ctx)
return ctx.Err()
```

The store accepts multiple stream types. The pair of type and ID names a
stream. Command IDs are scoped to the whole store. Use a distinct ID for
each logical request and reuse it with the same payload after a timeout
or lost reply. The transaction may already have committed. Retain command
outcomes longer than the maximum resend window.

A command checks the expected versions of both streams and changes their
heads, events, shard counters, snapshots, unique claims and outcome in a
single transaction. A rejected command can record its outcome without
moving either stream. A conflict can repeat the transaction and the
decision. Keep both free of external effects. Application SQL runs on the
application's own connection. See [the API migration notes](API.md#13-the-adapter-contract).

Each touched shard allocates a contiguous sequence by updating its head.
Concurrent writers to a hot shard contend on that key even when they
change different streams. A two-stream write can contend on two heads.
Additional workers can distribute independent work. They cannot increase
one shard's write concurrency. The timer worker reads an ordered deadline
index. Administrative request IDs share a counter within the domain.
Some administrative listings, outcome cleanup and request scans still
read a whole key range. Measure those operations with the intended data
volume. No distributed throughput or failover rate is implied.

Observers, replay, relays, reactions, steps, Send, scheduling, persistent
pause and failure controls use the same APIs as on PostgreSQL. Run
`ServeEvents` for external subscribers and `AdminServer` for the management
service and console. Progress and the reaction's internal writes commit
together after a position check. Application writes, remote commands and
broker acknowledgements remain separate commits. A crash can repeat
delivery. Deduplicate on the full source-scoped position in the destination.
Await confirms the named follower passed a position, including skipped
events. A skip does not establish that an external write succeeded.

Keep App clocks synchronized. The store uses host UTC for timestamps,
retention, timer deadlines and lease expiry. Clock skew can change
cross-shard timer ordering or cause early claims. Sequence checks protect
progress even if workers overlap. The 20-second leases are renewed every
four seconds. A stopped process leaves its claims until expiry. Notifications
poll heads and control counters every 50 ms. A database outage affects
every domain there. Operations fail or retry and resume from durable
positions when service returns. Independent databases have independent
failure boundaries.

The adapter sets a five-second transaction timeout and a retry limit of 20.
Large JSON values use 80,000-byte chunks within the original transaction.
FoundationDB key and aggregate transaction limits still apply. Allow for
base64 expansion, both log and history entries and all indexes. Large
appends, deletes and long reads can fail. Never split an atomic command
into independent commits to work around these limits.

### Recovery and format selection

`OpenStore` reserves a domain and source together in one transaction.
The layout must match `("store-v1", source, shards)`. Legacy layout 17,
a partial reservation, a mismatched owner or shard count, and legacy
domain records cause an error. If both reservations are missing, existing
store records or chunks also prevent initialization. These checks cannot
detect every incomplete restore. Readiness checks the binding and connectivity.
The embedded keys start with
`("urdr-store", domain)`. Overflow keys start with `("urdr-chunks", "urdr-store", domain)`.
The reservations start with `("dense", "layout", domain)` and
`("dense", "source", source)`. Keep all of them in the same consistent backup.

Fence writers and workers before switching databases. Restore the full
backup to an isolated destination. Reopen with the original identifiers
and shard count, check readiness, compare heads, claims and worker positions
and replay a known command ID before enabling traffic. Reconcile external
effects after a restore. Never run two writable copies of a source. To roll
back before accepting new writes, stop the destination and reopen the
untouched original. After new writes, reconcile those writes first.

### Upgrading from layout 17

The former Open and OpenWithOptions cluster clients and their audit API
have been removed. Replace the client and ConnectClient setup with the
OpenStore and New example above. Register stream types on the App. Assign
store-wide command IDs even for different stream types. Keep existing
PostgreSQL cluster clients on their current API.

There is no in-place converter, online migration or live shard resize.
For a new installation use a fresh database or unused domain and source.
Do not delete or rewrite reservations. A legacy stamp cannot serve as a
dense sequence, command token or subscription cursor. A migration needs a
separate, validated mapping of history, versions, outcomes, snapshots,
claims, worker positions, pending work and external receipt identities.
Until then leave the old data offline or continue with the original binary.

For rollback, fence all writers and restore a consistent full layout 17
backup to an isolated database, including the byte-string domain prefix,
reservations, audit and audit_cut keys. Use the matching old binary (for
example revision `e820e48`), original stream types, domain, source and shard
count. Run its full audit, check known outcomes, heads and subscriber
positions, and reconcile external effects and any writes after the backup
before directing traffic to one copy.

### Execution and capacity

The embedded engine uses its normal cache, version checks and conflict
retries. ExecuteSpeculative follows Execute locally. Its remote proposal
optimization saves an RPC on connected Apps. The old client could group
independent single-stream proposals in a stamped transaction. That path
depended on its own ordering and outcome protocol. Combining Store appends
would couple retries, transaction limits and failures across commands,
including two-stream writes and unique claims. Each command retains its
own atomic boundary. ObserveBatch and ReplayBatch still group deliveries.
Adding storage capacity does not change the logical shard count or move
a domain between databases. Measure again before sizing a deployment.
Historical [trials](FDB_HISTORY.md) used different storage and delivery paths.
