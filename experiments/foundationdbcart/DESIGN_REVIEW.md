# FoundationDB decision record, #28–52 through 9d4dd7b

**Keep PostgreSQL as the built-in store.** Keep dense A, direct writes,
full prefetch, one App per subscriber, one grant per Pull and serial reads
as experimental controls. The strongest Gateway recovery result is replay through
a manually selected second Gateway while FDB stays healthy. Automatic
native recovery, independent failure domains and scale-out remain open.

## What the prototype establishes

The [design](../../docs/FDB_DESIGN.md) proposes one FDB cluster per cell.
The [dense experiment](DENSE.md) serves six Connect methods for one stream
type. The [Gateway](_dense/gateway.go) checks source and layout at startup
and commits the head, history, dense shard log, counter and command outcome
together for an append. Preserve route, command ID and payload on retry.
An injected 1021 after success exercised replay. Real commit uncertainty
during a partition remains open.

[Delivery](_dense/delivery.go) checks the exact grant, generation, checkpoint
and contiguous prefix. After SQL commit and App exit before ACK, one
redelivery hit an existing receipt and the other subscriber progressed.
Passed confirms acknowledged progress. Apps must commit receipts with
effects and guard ordered updates. Lease timing assumes bounded clock skew.
Grant fencing does **not** fence a stale writer during ownership transfer.
The proposed per-bucket active generation check is absent from CommitDecision.

Keep [older Spot results](PAIRED_RESULTS.md) and [movement observations](PARTITIONED.md)
separate. The [old trial](_trial/service.go) uses a stamped feed and different
ACK semantics. Its hosts, rates and data placement cannot establish dense
capacity or HA. The following comparisons share local host resources.

## Decisions from saved runs

| Question | Evidence and decision |
| --- | --- |
| #31 Sparse B | [Closed-loop storage](../fdbpositions/RESULTS.md), long series (`../fdbpositions/raw/long.jsonl`). Distinct streams on one shard gained 1.987–2.005× with 974 → 0 conflicts per 98,304 successes. Four of 16 pairs breached the 10% latency limit across uniform, hot-head and sibling workloads. Reject advancement to App testing. A single hot head still serializes. Sparse cursors, lag and prefix membership would also need new contracts. |
| #32–33 Concentrated writes | At 512 offered/s (`raw/profile-campaign.log`), [H](DENSE_PROFILE.md) forced distinct heads onto shard zero. H had 25,872 conflicts, 14,953 successes and all 1,409 busy skips. Uniform U had zero conflicts and 16,351 successes. Scheduled p95 was 184–844 vs 4.5–11.5 ms. [Batching](DENSE_BATCH.md) passed only on concentrated writes through one Gateway. [Width one](DENSE_WIDTH.md) also passed there. With two Gateways, width eight beat width one but missed 81 slots vs one for direct writes in reverse order. Keep queues opt-in. |
| #34–35 Probe cost | [Eight probes](DENSE_PULL.md) cut busy U Gets/event 80–83% and ACK lag p95 26–31%, with more late skips in three of four pairs. [Adaptive](ADAPTIVE_PULL.md) passed 12/22 comparisons and fixed eight 9/22. Reject both defaults. |
| #36–38 Reproducibility | [128 and 512/s](PROFILE_VARIANCE.md), [retained history](HISTORY_CONTROL.md) and [settled distribution](SETTLED_HISTORY.md) failed to establish stable controls. [Event timing](EVENT_TIMING.md) stopped twice at 5.58% and 5.51% full memory PSI avg10. Neither reverse pair finished. The [rotation retry](ROTATION.md) attributed 52–69% of U tail time to earlier Pull and ACK activity. Probe overhead remains unresolved. |
| #39–43 Extra consumers | [Two Apps](SUBSCRIBER.md) improved U ACK tails but both write percentiles rose in seven pairs. [Client signals](DEMAND.md) missed backlog or signaled too late in drain. [Spare scans](LANE_PROBE.md) cost more than allowed. [Eight checks](LANE_CUTOFF.md) passed 16/16 diagnostic screens, yet [wake](WAKE.md) passed no complete block on changed layouts. Reject adoption. |
| #44–45 Multiple grants | [Offline bounds](MULTI_GRANT.md) justified trying two independent grants. [Pairing](PULL_PAIR.md) saved 15.99% of successful Pulls and only 0.37% of response bytes. One of eight comparisons passed all paired gates. Six of eight cells exceeded 1.2× tail spread. Reject pairing. |

Clock failures count against qualification. Negative wall starts affected
193 slots (`raw/subscriber-report.log`), 329 slots (`raw/lanes-report.log`)
and 119 and 58 slots (`raw/wake-report.log`) in separate trials. Preserve
monotonic scheduled durations and all unsent counts. Do not repair wall
timestamps or infer cross-process ordering from them.

## Reads and recovery

* **#46–47, unresolved.** [Paired write p99](WRITE_TAIL.md) worsened by a
  median 779 µs despite a lower median of trial p99s for pairing. Retries alone
  cannot explain the tails. [First-attempt tracing](FIRST_ATTEMPT.md)
  completed 5/32 trials before 5.94% PSI (`raw/firsttime-report.log`).
  No reversed traced block finished. [Overlap](READ_OVERLAP.md) found both
  RPCs elevated on only 9/21 clean H tail commands at width two. Ideal
  method overlap saved a modeled 7.25% at uniform width one, below 10%.
* **#48–49, functional only.** The [memory contract](READ_CONTRACT.md)
  and [private Connect tests](READ_RPC.md) preserved saved-result priority,
  cancellation and pinned replay. Combined lookup and first page used one
  fresh read RPC instead of two. Parallel reads can waste history on hits.
  Neither result measures native speedup.
* **#50, native pass.** [FDB 7.4.8](READ_NATIVE.md) passed serial, parallel
  and combined [functional checks](_read/transport/native_fdb_test.go).
  Each mode ended with head and counter 35, 35 records per copy and 37
  outcomes including two at zero.
* **#51, manual pass.** A exited 42 (`raw/read-recovery.log`) after commit.
  EOF and four retries to A ended Unavailable. [Explicitly switching to B](READ_RECOVERY.md)
  recovered version 1, state 2 and the original scoped token even after
  version 2, with no second commit for ID 1.
* **#52, native unknown.** 5.10% PSI (`raw/read-endpoint.log`) stopped the
  single-URL run before native test output. The [loopback follow-up](READ_ENDPOINT.md)
  used one process and shared memory. On EOF the [proxy](_read/transport/endpoint_proxy_test.go)
  returned 502 without resending. One client retry recovered via B in all
  modes. Both down exhausted four retries and cancellation prevented retry
  in the race run (`raw/read-endpoint-memory-race.log`). No process death,
  persistence or scoped token was tested there.

## Next gates in priority order

1. **End-to-end recovery.** Keep pressure stops in force. After separate
   admission on a suitable host, complete native #52 with both-down and
   cancellation controls. Require one durable outcome, original scoped
   token, exact copies and no second commit. Then lose an endpoint replica
   and a Gateway independently. Measure failed requests and recovery time.
2. **Cell safety.** Implement transactional ownership fencing before moving
   writes. Interrupt cutover, race stale routes and reconcile original
   tokens, grants, checkpoints and SQL receipts. Require one writer and
   zero gaps or duplicate effects. Test database process, host and zone loss
   separately with redundant ingress and storage. Verify unaffected cells
   progress and measure outage and catch-up against predeclared budgets.
3. **Capacity.** Follow [distribution gates](../../docs/DISTRIBUTION.md).
   Vary Gateway count and storage placement independently. Verify existing
   key owners move against a no-add control. More Gateways leave shared
   counters and cell failure risk intact. Interleave four stable controls
   per layout (tail max/min ≤1.2) before comparing reads at matched arrivals,
   age and durability across U, H and one hot cart. Require gains beyond
   drift with audited goodput, misses, errors, conflicts, CPU, write and
   ACK p95/p99 and cold-lane progress within agreed limits.
