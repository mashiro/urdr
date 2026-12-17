# Time between acknowledgements on one shard

Use [the direct write trial](READ_PATH.md) and the default single writer,
four readers, 64 counters and one in-flight Pull. Each database starts
fresh. Keep the two subscriber workers, two gateways, exact audit,
SQL receipts, ACKs, HTTP timings and all original load checks.
Measure on the local shared Docker host. No network clock correction
is needed between the writer and subscriber in the same container.

## Observation

Build with the mode 2 instructions in [write timing](WRITE_TIMING.md).
Apply [the timing patch](raw/ack-visit.patch) to the temporary copy of
cluster_client.go immediately after the first-write patch in first-write.sh.
Use the resulting systemtest-first binary for the subscriber too. The
measured overlay used this test build for all test roles. Keep the
gateway build separate. The patch prints one line for each successfully
acknowledged grant. Logging follows the timed section but can delay
the next call. Use identical instrumentation on both sides.

Each VISIT contains ACK return time in Unix microseconds, shard number,
event count, sum of event ages in microseconds, then three durations in
microseconds. Pull includes waiting for the gate and response decoding.
Apply includes record conversion and the SQL callback. ACK includes
the complete client call. Age starts at RecordedAt during the writer's
transaction before commit and ends when the subscriber sees ACK success.
It excludes initial HTTP queuing. It can include time in previous grants
in the same shard.

Sort successful visits by ACK return. Select those in seconds [10, 50)
of each stage. Include the preceding visit from warmup for the first
gap on each shard. Measure both the elapsed time and the number of
grant completions between successive visits, including the later visit.
A strictly rotating sequence gives a distance of 64. As a check on scale,
a uniformly timed arrival in a gap of length T waits T/2 on average
until the next endpoint. Weight by time to get sum(T²)/(2 sum(T)).
An event may miss the next grant's read cut. Timing can also correlate
with arrivals, so this is an estimate.

## One starting shard per subscriber

At d3c53a7 compare independent gateway cursors with a temporary
subscriber hint. Use control A, hint A, hint B, control B. On entering
the existing single slot, start at zero and increment by one modulo 64
per Pull across both gateways. Pass the index in a private header,
using it only in the stamped 64-shard fixture. Keep all fallback probes,
validation, conflict reads and grant expiry. A test starts both gateways
at shard zero with 33 events there and one on shard one. Pull through
alternating gateways and ACK directly between calls. With 32-event
pages the control returned shard zero twice. The hinted client visited
0, 1, then 0 by fallback. Test both engines with the race detector.

Require both hinted runs to pass all gates, lower mean event age and
pending across scored stages and stay within 10% of the matching
control's peak pending and final HTTP p99. Age is event weighted,
pending uses all 120 one-second samples. The remaining columns cover
stage three. Durations are milliseconds.

| Run | Age | Mean pending | Peak | HTTP p99 | Distance p95 | Gap p95 | Estimated wait | Measured age |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cursorA | 151.60 | 1215 | 3392 | 58.54 | 79 | 453 | 163 | 168 |
| turnA | 165.59 | 1346 | 5110 | 79.41 | 64 | 593 | 220 | 226 |
| turnB | 173.47 | 1378 | 4299 | 95.90 | 64 | 766 | 259 | 267 |
| cursorB | 191.93 | 1553 | 6273 | 123.74 | 78 | 780 | 272 | 280 |

All four qualified individually. Reject the hint because A regressed.
More even ordering by grant count did not ensure faster service in
wall time. In cursorA the last stage averaged 4.59 ms for Pull, 1.17
for apply and 2.80 for ACK. Mean time between visits was 275 ms.
The grant cycle accounts for much of the observed age even though
ACK/s remained high.

## Concurrent audit

Use whole seconds relative to the first warmup within scored time.
Audit completion timestamps are truncated to seconds. For completion
e and duration d, count seconds wholly inside [e+1-d, e) as exposed.
Count seconds disjoint from every [e-d, e+1) as outside. Discard
ambiguous boundaries. Group by ACK return. Stage three had these
values, with exposed seconds first in each pair.

| Run | Seconds | Grants/s | Events/s | Mean age ms |
|---|---|---|---|---|
| cursorA | 7 / 28 | 197 / 240 | 8176 / 8193 | 184 / 166 |
| turnA | 13 / 22 | 122 / 189 | 8232 / 8099 | 296 / 188 |
| turnB | 15 / 20 | 101 / 166 | 8197 / 8217 | 352 / 209 |
| cursorB | 14 / 21 | 106 / 178 | 8145 / 8230 | 370 / 222 |

All four processed fewer grants/s during the scan, with larger batches.
An already slow system can also extend the scan. This association does
not establish that the audit alone caused the delay.

## Data

The trial rows (`raw/ack-visits-local.jsonl`) extend the read path
format. visitCount and visitedEvents include warmup and drain and must
match PROJECTION calls and events. Each stage stores visits.totals
by shard, ages summed over events and squares summed over gaps in
microseconds squared. Other visit arrays hold count, sum, median, p95,
p99 and maximum by nearest rank. size counts events per grant, cycle
counts completion distance and gap, pull, apply and ack use microseconds.
Each scan row gives second, grant count, event count and summed age,
Pull, apply and ACK times.

## Log decoding

The range audit decodes every log key, validates the event, and
keeps the packed history suffix, stamp and original bytes for
comparison. Check the log prefix, the tuple tag from the pinned
binding and exactly twelve stamp bytes before calling decodeStamp.
Reuse one protobuf destination in the audit loop. Unmarshal resets
it between rows. Pull still gives each returned record its own
destination. The layout, full byte comparison, shard validation,
transaction and renewal rules are unchanged.

TestOwnerLogStamp covers a nontrivial stamp including the maximum
ordinal, another prefix, another tag, trailing bytes, truncation
and empty keys. The previous helper accepted a different prefix
when called directly. Normal FDB range selection already constrained
the prefix. No stored corruption was observed.

Repeat [the isolated comparison](SHARD_AUDIT.md) with count 5 on
d3c53a7 and on the changed decoder. Use the first ownerfake build
and the same Apple M3. Each iteration checks 16,384 events.

| Decoder | Times in ms | Median bytes | Allocations |
|---|---|---:|---:|
| Tuple unpack | 5.885 / 5.887 / 5.840 / 5.858 / 5.828 | 8484048 | 180430 |
| Checked stamp | 5.129 / 5.017 / 5.004 / 5.028 / 5.013 | 6124862 | 131279 |

The median time fell 14%, bytes 28% and allocations 27%. Keep this
local optimization with its malformed-key coverage, conditional on
both storage race suites and full reconciliation. To count a service
improvement require both fresh runs to qualify, lower mean age and
pending, shorter last-stage scan and no more than 10% higher peak
pending or final HTTP p99 than the original cursor with the same letter.
Keep the original gateway cursors. Run A then B after the cursor series.

| Run | Mean age ms | Mean pending | Peak | Last scan s | Last HTTP p95 / p99 ms | Last ACK/s |
|---|---:|---:|---:|---:|---|---:|
| fastA | 161.57 | 1300 | 4972 | 11.39 | 55.22 / 88.88 | 8192.66 |
| fastB | 196.17 | 1585 | 4579 | 17.43 | 64.36 / 83.66 | 8164.44 |

No service improvement established. The matching cursor scans took
9.26 and 16.07 seconds. Both new mean ages increased. Only fastA
qualified. The last three stage-two pending means of fastB rose from
1,039.2 to 1,186.2 to 1,264.6. During the last scan the new trials
completed 155 and 100 grants/s versus 228 and 173 outside, with
mean ages of 260 and 373 ms versus 173 and 221. The association
persisted despite faster isolated decoding. All six trials reconciled
1,294,336 events, ACKs and SQL receipts and 2,588,672 units each
with zero HTTP errors, lost, invalid or unconfirmed events. Each
captured successful visits covering all 1,228,800 unseeded events.

See [audit load](AUDIT_LOAD.md) for the shifted workload and resource samples.
