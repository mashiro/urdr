# Bounded write metadata

A command rewrites the stream head while the authoritative body stays
immutable. A full 32-entry head carries 704 bytes. With uniform runs
of one-event decisions, the mean new head is 363 bytes. Try sealing
after eight decisions instead (176 bytes maximum and 99 on average).
This changes neither the number of point reads per proposal nor the
single-transaction durability boundary. It creates more directory keys
and can cost more on history reads. A hot stream still serializes at
the same head. Split work across independent streams and cells to
scale out. Never mix sizes in one domain. A migration would need an
offline directory rebuild and verification against the immutable log
before switching traffic, with the old domain retained for rollback.

Use the [extended run](HYBRID_EXTENDED.md) with the default Bloom
setting and HYBRID_SMALL_HEAD=1. Compare the last four blocks, total
storage and transaction writes, p95 and replay times with the original
layout. Require a reproducible late throughput gain without loss of
correctness or unbounded ACK backlog before adoption.

The local free-space guard interrupted two full-length controls after
writes. For the paired runs use the same extended exports, overriding
the duration for both arms to eight blocks of 32,768 appends. Each
active cart gets 1,024 updates. Keep the same 32,768 initial creations
and full verification. The new domain uses layout ID 12 instead of 11.
The test opens both peers, checks a slice spanning six blocks and
rejects reopening the same domain at the original size.

```sh
export HYBRID_DURATION=medium FDB_WHOLE_KEY=0
for size in 1 0 0 1; do
  HYBRID_SMALL_HEAD=$size ../../bin/fleet-lock bash hybrid.sh
done
```

## Results

Rates divide successful commands by elapsed write time, excluding
creation, drain and subsequent reads. Late means blocks five to eight.
p95 and p99 are the highest block percentiles, in milliseconds.
Writes are storage and transaction process MiB during appends, taken
from Linux process counters. Replay is seconds to reconstruct every
active stream in 32-event windows from FDB. Lag is measured in events
at the end of appends, before drain.

| Run | Entries | Appends/s | Late/s | ACK/s | p95 | p99 | Writes MiB | Replay s | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-medium-a.txt`) | 8 | 17,230 | 15,873 | 17,187 | 30.78 | 46.42 | 174 + 202 | 6.35 | 408 |
| B (`raw/hybrid-medium-b.txt`) | 32 | 13,840 | 12,391 | 13,784 | 39.07 | 119.39 | 242 + 267 | 6.20 | 863 |
| C (`raw/hybrid-medium-c.txt`) | 32 | 10,657 | 10,719 | 10,641 | 43.34 | 72.70 | 242 + 267 | 7.31 | 158 |
| D (`raw/hybrid-medium-d.txt`) | 8 | 14,279 | 11,489 | 14,193 | 41.91 | 60.37 | 188 + 203 | 9.17 | 1,335 |

All four passed final checks on 294,912 commands each. No storage
transaction retried. The two eight-entry runs pooled 15,616/s versus
12,042/s for 32. Smaller heads reduced measured write bytes across
the two FDB processes by 23–26%. The host had concurrent filesystem
activity and large changes in free space, so the rate difference is
not an estimate of isolated speedup. Replay was slower in both pairs.
Keep the smaller layout experimental. Check a fresh 16-block pair
after host space has recovered, using the same settings except
HYBRID_DURATION=extended with the 32-entry layout first.

## Longer pair

Both trials passed all checks on 557,056 commands with no transaction
retries. Both used default Bloom settings. Rates exclude creation as
before. Late covers blocks 13–16. Times are in milliseconds.

| Run | Entries | Appends/s | Late/s | ACK/s | p95 | p99 | Mean read | Mean commit | Writes MiB | Lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| E (`raw/hybrid-extended-e.txt`) | 32 | 10,386 | 11,572 | 10,371 | 51.30 | 94.53 | 8.82 | 12.57 | 583 + 534 | 258 |
| F (`raw/hybrid-extended-f.txt`) | 8 | 15,872 | 14,632 | 15,817 | 31.46 | 52.28 | 6.47 | 7.60 | 424 + 405 | 1,334 |

Unrelated file deletion and filesystem event processing were active
on the host during E. Host free space rose by over 10 GiB during
writes. Do not use these rates to infer an isolated effect or compare
Bloom settings. FDB process writes fell 26%, consistent with both
short pairs. Rebuilding active carts from FDB took 12.97 and 13.05
seconds respectively. Use eight entries in subsequent experiments
to reduce write volume. The default remains unchanged.
