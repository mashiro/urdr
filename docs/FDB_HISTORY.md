# FoundationDB design history

The [current client](FOUNDATIONDB.md) uses layout 21. The
[Fleet workload](../tools/fleet/README.md#foundationdb-workload) exercises one database
through that client. No historical rate describes this configuration.

- [Position comparison](https://github.com/mashiro/urdr/blob/7452ca5/experiments/fdbpositions/OWNED.md).
  Per-shard counts measure lag. Commit stamps and ordinals order events
  without reserving a dense sequence before commit. Keep the complete
  source-scoped position for deduplication.
- [Delivery study](https://github.com/mashiro/urdr/blob/7452ca5/experiments/foundationdbcart/STAMPED.md).
  Grants fence stale acknowledgements. Periodic audits check the log
  against stream directories. Detection can lag a delivery.
- [Joined service](https://github.com/mashiro/urdr/blob/7452ca5/experiments/foundationdbcart/HYBRID_JOINED.md)
  and [packet study](https://github.com/mashiro/urdr/blob/7452ca5/experiments/foundationdbcart/HYBRID_PACKET.md).
  Co-locate the App and client, batch distinct streams and retry a
  stale proposal from durable state. The cart owns its snapshot format.
  The SQL observer commits independently and checks duplicates on replay.

## Reproduce the published comparison

The [replicated pair](https://github.com/mashiro/urdr/blob/19afdb4/experiments/foundationdbcart/HYBRID_FLEET.md)
ran two independent shops at a fixed offer with a shared driver and SQL
host. Recompute the combined append rate from the published fixtures
in the current checkout with
`go test -count=1 -v ./tools/fleet -run '^TestHybridSummary$'`.
This checks the timing and counts only. It cannot prove placement, SQL
effects, acknowledgement or telemetry coverage.

To reconstruct the historical controller offline with cached modules,
use a disposable checkout of the patch base.

```sh
git worktree add --detach ../urdr-pair-replay 19afdb4
cd ../urdr-pair-replay
git apply --index --unidiff-zero experiments/foundationdbcart/raw/hybrid-fleet.patch
go test ./tools/fleet/... -run '^TestPair$'
go build -o bin/fleet-pair ./tools/fleet
```

The [complete archive](https://github.com/mashiro/urdr/tree/7452ca5/experiments)
preserves the dense layouts, overlays, analysis scripts and earlier
deployment procedures. They depend on revision-specific protocols,
trial key formats or operator-held inputs. Restore a separate copy with
`git worktree add --detach ../urdr-trials 7452ca5`. Raw measurements and
machine records remain with the operator. Use the current Fleet guide
for permissions, cost limits, locking and cleanup.
