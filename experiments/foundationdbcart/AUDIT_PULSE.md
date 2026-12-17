# Time inside each audit

Start from 5359595 in a disposable experiment directory. Apply
[the priority patch](raw/audit-low.patch), then
[the probe](raw/audit-pulse.patch) with `patch -p1 -F0` for each.
Use the [priority setup](AUDIT_PRIORITY.md) with fresh databases,
six stages of 8,192 AddItem requests/s and a 1,024 MiB RocksDB
block cache. Change only the periodic verifier during load.
TestStampedLowRead failed on a missing renewal observation before
instrumentation. Run the stamped race tests on both local engines.

Mark the start of each cut, log page, history page, tail page and
renewal. Include processing up to the next mark, so a log interval
includes decoding and may overlap a prefetched read. Count fallbacks
out of the one-second window. Sample progress every 250 ms, log
intervals over 100 ms except sleep and sample the main goroutine
after 500 ms without progress during a scan. Samples estimate the
time split. They cannot attribute a page duration to disk alone.

## Repeating the low priority run

Pass seven finished in 17.55 s. The 55 s quiet interval from the
previous run did not recur. The longest interval between ticker
samples was 260 ms and the longest observed step was 154 ms.
There were no fallbacks. Renewal still missed the 90 s deadline.

Pass eight took 27.83 s with no individual checks of overflow rows.
After the normal 30 s pause, pass nine took 40.76 s. Of 163 samples
during that pass, 42 covered log pages, 57 history pages, two cut
selection and 62 individual history verification in tail pages.
All three steps over 100 ms in that pass were tail pages. The span
was 98.58 s. Stage six ACKs held at 2,496,176 in the last two
scored samples. Drain took 7.55 s. There were 92 duplicate SQL
inputs and the final 2,523,136 receipts matched. The verifier alone
after drain made 1,821 read transactions in 10.64 s.

A separate issue appeared before the tail. Pending reached 49,585
in stage five, with HTTP p99 of 429 ms. Removing point reads after
the prefix cannot by itself fix this earlier queue.

## Normal priority

Normal A failed before frozen comparison. Pass nine started 253.407 s
after the first offer. It lasted 52.65 s with 71 of 211 samples in
tail pages. The longest step was 216 ms. The renewal span reached
102.51 s, but the client was already struggling before expiry at
293.54 s. From 279.84 to 304.86 s the container's TCP active opens
rose from 1,241 to 88,606 and throttled CPU periods from one to 70.
This includes every process. The offer client has a three-second
timeout and stage six p99 reached 3.13 s. These readings cannot
identify the origin of the first slowdown.

Stage six had 143,311 errors and 15,784 slow dispatches. The final
audit found 2,379,825 confirmed events including seed, 76,582 events
present despite request errors, 66,729 absent after errors, no lost
confirmed events and no invalid records. All 2,456,407 stored events
had ACKs and SQL receipts. There were 52 duplicate SQL inputs.

Normal B also failed before frozen comparison. This time the
86,595 errors and 9,938 slow dispatches were in stage four. Pass
seven ran from 168.70 to 195.34 s, had no tail samples and no steps
over 100 ms. Active opens rose from 836 at 189.79 s to 54,892 at
204.80 s. The first renewal violation came much later, during pass
nine. Of the failed requests, 47,858 had persisted and 38,737 were
absent. All 2,484,399 stored events reconciled. This failure
precedes both tail verification and renewal expiry.

## Testing the entry ceiling

In a disposable copy change the iteration count in
TestStampedRangeTail from 128 to 256. On 65,537 small events it
reported 32,769 history point checks. Change the limit in
compareRanges from 32,768 to 65,536. Retain the 8 MiB encoded
budget, 256-row pages, one second window and all point checks past
the bound. The larger map has additional memory overhead. On both
engines under the race detector, the test now requires one point
check and fences delivery on removing that last history record.

For the frozen comparison use the same total and the same process
limits with eight stages of 6,144/s. Require complete reconciliation
before shutting down the subscriber, periodic verifier and writer.
Run TestAuditComparison in new, old, old, new order on this one
database. Both builds include the progress marks, without the ticker
in the test binary. Require fewer ReadTransact calls and at least
15% lower elapsed time in each pair to proceed to a live test.

| Pass | Entry ceiling | Read transactions | Seconds |
|---:|---:|---:|---:|
| 1 | 65,536 | 128 | 4.456 |
| 2 | 32,768 | 1,821 | 10.944 |
| 3 | 32,768 | 1,821 | 10.731 |
| 4 | 65,536 | 128 | 4.382 |

The new scans saved 59.3% and 59.2% of elapsed time. Each shard
needed just the cut and the comparison. These are calls to
ReadTransact, excluding internal retries and the renewal write.
The original bound left at least 425,984 of 2,523,136 events outside the
prefixes on 64 shards. The unmodified writer, key layout and data
permit reverting the verifier independently. Wider records can
still hit the byte limit first. A longer history will again exceed
the prefix and require individual checks.

## Live comparison

Use the larger ceiling only in the verifier, at normal priority.
Repeat eight stages at 6,144/s and six at 8,192/s. Keep the 90 s
deadline and previous [service criteria](BLOCK_CACHE.md).
Use one frozen pass of the same verifier on success.

| Run | Longest scan s | Renewal span s | Min HTTP/s | Min ACK/s | Peak pending | Worst HTTP p99 ms | Growing stages |
|---|---:|---:|---:|---:|---:|---:|---|
| slowPulse | 36.38 | 87.36 | 6,142 | 6,127 | 3,642 | 109.8 | none |
| slowRoom | 25.10 | 74.83 | 6,138 | 6,119 | 3,346 | 185.6 | 4 |
| fastRoom | 29.52 | 86.96 | 8,183 | 8,118 | 27,298 | 469.6 | 2 |

All three reconciled 2,523,136 events, ACKs and receipts, with
5,046,272 units and no duplicates, HTTP errors or slow dispatch.
Both larger-ceiling runs finished without tail samples or expiry.
Both failed the backlog trend check. In slowRoom the four ten-second
means in stage four were 624, 723, 983 and 1,477 pending. In
fastRoom stage two they were 1,188, 1,119, 1,147 and 1,386.
Those occurred before the old ceiling was reached. The fastRoom
margin was only 3.04 s. Earlier passes were already expensive.
The fastRoom stage five HTTP p99 reached 470 ms while the preceding
eight scans had no steps over 100 ms. A faster auditor does not
establish a higher sustainable rate. Keep the change for the paired
reduction in audit work and elapsed time on this dataset. Repeated
high-rate trials are still needed to assess reliability. None of
these runs explained the original 55 s quiet period.

Data (`raw/audit-pulse-local.jsonl`) uses the
[priority format](AUDIT_PRIORITY.md) for stages, final checks, CPU
and passes. Fast and slow denote 8,192 and 6,144/s. Pulse and room
denote the original and increased ceilings. Scan rows give optional
build name, read calls and microseconds. Table rows give relative
start, duration and renewal span in ms, mark count if available,
cumulative fallbacks, samples, log, history, tail and cut samples,
slow steps and maximum slow step ms. Gap is the longest sample
interval in microseconds. Ticks omit sleep and give relative
microseconds at sample and step start, phase, shard, mark number
and cumulative fallbacks. Slow rows give relative start and end
microseconds, phase, shard and mark number. No stack sample
triggered. Timing includes the probes.

The writes arrays flatten each [WRITES row](WRITE_TIMING.md)
in stage and interval order. In fastRoom stage five, the 26 slowest
sampled requests per scored ten seconds spent 28.075 of 31.373
combined seconds acquiring an HTTP connection (89.5%). All 104
were valid. This includes queueing behind earlier requests. It
does not identify why they held their connections. Increasing
the connection limit previously shifted time into the server.

See [connection holders](CONNECTION_HOLDERS.md) for the earlier requests
in flight when connection acquisition slowed.
