# Avoiding cold lookups for new command IDs

A fresh opaque ID can require a random read of a growing set of
outcomes, even when the cart itself stays hot. Test a bounded
process-local membership index. Its only positive authority is FDB:
a possible match, cold start, eviction, or unseen writer must read
the existing outcome and compare its payload. Negative answers are
usable only after a transactional read of a matching durable head.

Keep an eight-byte decision count in the head, including rejected
and empty outcomes. The stream version alone cannot detect a peer
recording an outcome with no event. The count and outcome must be
written in the same transaction. Publish a new local membership
entry only after a confirmed commit extending a complete prefix.
A retry must forget speculative updates. A concurrent peer changes
the conflict-read head or invalidates the local prefix. Skip the
outcome read only for a definitely new ID at that exact prefix.
Stored outcomes, stamps, log and history remain authoritative.

Test empty decisions, a peer rejection without version advance, a
duplicate from the first packet with the same or a different payload,
out-of-order local publication, eviction, restart and mixed packets.
Bound memory. One stream still serializes on its own head. More peers
can reduce hit rate. Backups require a cold process restart. Never
reuse a membership index across restores, cells or source changes.
No changes to command API, durability, log positions or ACK fencing.

## Position and count are independent

Keep the [commit-ordered log](STAMPED.md). The SCN analogy here is a
stable committed position. Its concrete encoding is a FoundationDB
versionstamp plus an ordinal within the transaction, scoped by source
and shard. Pull seeks past the last position. ACK stores the end of
the validated grant. Passed checks the actual log key and directory.
The shard event count supports backlog and page sizing. Stream version
counts events in one stream. Only the new head suffix counts decisions,
including those producing zero events. No reader orders by that suffix.

Layout 16 uses the short stream-first keys. Use a fresh domain.
Migration requires counting all outcomes per stream under quiescence,
rewriting all heads and verifying the result before changing the
binding. Restore the old layout only with a matching data snapshot.
The index retains up to 1,048,576 decision fingerprints per process.
On overflow it drops the index. Existing streams then use FDB, as on
restart. A fingerprint collision causes a full lookup. Only a complete
prefix can exclude an ID. A hot stream keeps its normal head conflict.
The new counter adds no shared writes between unrelated streams.
These guarantees assume only the bound writers mutate a healthy FDB
database. This experiment does not tolerate manual rollback of a head.

Use the [short key comparison](HYBRID_SHORT.md) with HYBRID_SHORT_KEYS=1.
Compare the late rate, physical reads, lag and worst p95 and p99
in both orders. SKIPPED counts avoided packet lookups including
first writes and any retried probes. Check exposed risks separately
with fresh processes and a peer writing a no-event rejection.

```sh
for index in 1 0 0 1; do
  HYBRID_DECISION_INDEX=$index ../../bin/fleet-lock bash hybrid.sh
done
```

The table uses wall time including block boundaries. Late covers
the last four of eight append blocks. p95 and p99 are the highest
per-block values. Read and commit are mean times weighted by packet
members. MiB counts storage-process physical reads during appends.
Lag is the number of unacknowledged events at the final boundary.

| Trial | Index | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Read ms | Commit ms | MiB | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-index-a.txt`) | true | 27249 | 25810 | 26121 | 23.61 | 33.50 | 2.93 | 4.70 | 0.00 | 10856 |
| B (`raw/hybrid-index-b.txt`) | false | 21862 | 20880 | 21750 | 21.40 | 32.96 | 5.12 | 4.85 | 15.82 | 1358 |
| C (`raw/hybrid-index-c.txt`) | false | 21550 | 20057 | 21548 | 23.00 | 40.77 | 5.18 | 4.90 | 15.77 | 18 |
| D (`raw/hybrid-index-d.txt`) | true | 27246 | 25781 | 26667 | 23.44 | 32.51 | 2.90 | 4.71 | 0.00 | 5574 |

All four runs reconciled 294,912 events each without write retries.
The two peers avoided 293,786 and 293,714 packet lookups in A and D.
Physical reads here are process I/O counters, not FDB logical reads.
The pooled append rate rose from 21,705/s to 27,248/s (+25.5%).
Late throughput rose from 20,460/s to 25,796/s. CPU per append fell
from 196.5 to 165.8 microseconds excluding SQL. Worst p95 grew in
both orders. Pooled ACKs rose from 21,649/s to 26,394/s but trailed
writes. Outstanding rows drained in 275 ms and 163 ms in A and D.
This is a short screen with warm affinity and a complete prefix on
each writer. It does not demonstrate steady throughput after eviction.
Test live delivery before a longer hold.
