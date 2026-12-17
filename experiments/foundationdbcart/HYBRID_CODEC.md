# Isolate the joined App's local snapshot codec

Use the same [shared cart model](HYBRID_LINES.md), three rotating
SKUs, unary HTTP endpoint, speculative proposals, conflict-tracked
FDB commits, live SQL copy and final proofs. Use the existing typed
SnapshotWith hook to change only the process-local snapshot. This
does not change protobuf events, the durable log or PostgreSQL data.
The binary codec writes the total and a count followed by length-prefixed
SKU bytes and signed 32-bit quantities. The count distinguishes nil
from an empty map. Ordering is immaterial because this value is never
used as a hash, replicated, persisted or shared between processes.
Each decode owns a fresh map. Rebuild after restart from durable events.

Check round trips, truncated and malformed lengths, duplicate keys,
trailing bytes, nil and empty maps, negative values and isolation
after mutation. Run the restart and lost-state tests with both codecs.
The benchmark includes encode and decode of a cart with three SKUs
and excludes HTTP, FDB and delivery. Run from this directory with

```sh
../../bin/fleet-lock go test _dense/hybrid_{binary,codec}_test.go \
  -bench BenchmarkCartSnapshot -benchmem -benchtime 500ms -count 3
```

Local host results (`raw/hybrid-codec-bench.txt`) on Apple M3 had
median round trips of 1,056 ns in JSON and 192.4 ns in binary.
Allocations fell from 16 to seven, and allocated bytes from 440 to
336. Saving under one microsecond per operation on the host may
not translate into a detectable throughput gain inside Docker.

Repeat the [one-cell settings](HYBRID_LINES.md) with HYBRID_DURATION
set to sustained. Use HYBRID_MODEL=lines then HYBRID_MODEL=binary,
comparing joined CPU per append, wall rate, last eight blocks,
slow blocks, tails and SQL progress. Retain all correctness gates.
Repeat in reverse order before concluding that either codec helps.

## First 40-block pair

Each run appended 1,310,720 AddItem events after 32,768 initial calls.
Rates use wall time between block ends. Late covers blocks 33–40.
Below counts blocks slower than 20,000/s. CPU is joined App and
Gateway microseconds per append. Tail values are the highest block
percentiles in milliseconds.

| Codec | Appends/s | Late/s | ACK/s | CPU | Extra attempts | Below | p95 | p99 | Peak lag | Final lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| JSON (`raw/hybrid-model-sustained-lines-first.txt`) | 24,613 | 22,428 | 24,408 | 80.86 | 3,720 | 4 | 52.63 | 111.24 | 41,473 | 10,915 |
| Binary (`raw/hybrid-model-sustained-binary-first.txt`) | 25,425 | 23,823 | 25,277 | 78.80 | 3,866 | 1 | 28.11 | 45.67 | 42,461 | 7,630 |

Binary gained 3.3% overall in the first pair. Member-weighted reads
were 3.20 ms in both runs. Commit fell from 5.35 to 5.13 ms. Do not
credit a local codec for the full difference in FDB commit time.
The slowest append blocks reached 15,032/s for JSON and 18,949/s
for binary. Neither arm held 20,000/s throughout.

At peak lag, JSON block 32 spent 4.20 worker-seconds saving and
acknowledged 7,936 records in 1.21 seconds. Binary block 35 spent
4.43 worker-seconds saving and acknowledged 5,632 in 1.19 seconds.
The four copy workers include SQL commit time in save. The final
drains took 665 and 66 ms respectively. Both runs verified every
HTTP result against SQL, rebuilt history and passed FDB log and
subscriber progress checks.

## Reverse order

| Codec | Appends/s | Late/s | ACK/s | CPU | Extra attempts | Below | p95 | p99 | Peak lag | Final lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Binary (`raw/hybrid-model-sustained-binary-second.txt`) | 25,427 | 23,987 | 25,427 | 78.38 | 3,806 | 0 | 22.88 | 36.59 | 37,170 | 15 |
| JSON (`raw/hybrid-model-sustained-lines-second.txt`) | 20,129 | 19,335 | 20,128 | 99.75 | 4,203 | 18 | 34.77 | 69.43 | 917 | 37 |

The slowest blocks reached 21,240/s and 15,429/s. Both drains
took under 5 ms. Both runs passed SQL, replay, log and ACK checks.
Binary led in both orders and stayed within 0.01% across runs.
Only the second binary run exceeded 20,000/s in every block.

The second JSON run also saw slower FDB reads and commits
(4.19 and 6.24 ms versus 3.17 and 5.13 ms for binary). Joined CPU
grew by over 21 microseconds per call, far beyond the isolated
codec saving. This shared-host comparison cannot attribute the
whole gain to encoding. Use binary for the next SQL experiment to
keep the incoming rate high. A smaller queue with slower incoming
writes alone would be weak evidence of better replication.
