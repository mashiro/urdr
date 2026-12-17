# Low-priority reads for the periodic verifier

After [bounding the block cache](BLOCK_CACHE.md), the high-rate
trial still had under a second of estimated renewal margin. Check
whether reducing only the periodic verifier's read priority improves
HTTP p99 without losing delivery. Keep the 90 s deadline, pause,
write priority and full comparison.

Use 614af62 and apply [the test overlay](raw/audit-low.patch)
with `patch -p1 -F0 <raw/audit-low.patch` in a disposable experiment
directory. Build the auditor and run the stamped race suite on both
engines. TestStampedLowRead first failed because option errors were
ignored. It now verifies no renewal on an option error, checks that
both cut and prefix reads set the option, then removes history and
confirms that Pull is fenced.

Repeat the fast setup in BLOCK_CACHE.md four times with separate
databases, in normal, low, low, normal order. Use the same instrumented
auditor for all four and set AUDIT_LOW=1 only for the middle two.
The wrapper calls SetReadPriorityLow before each read transaction
callback, including retries. Other processes and the post-load
comparison retain their previous binaries. Set storage logging
delay to 0.25 s and extract StorageMetrics as in [the read burst
study](READ_BURSTS.md). Compare against PASSCLOCK start and end
times. These include renewal. Require low reads to be visible in
storage snapshots, both low trials to pass all previous service
checks and both to reduce worst-stage p99. Require peak pending,
mean ACK age and longest renewal span within 10% of their respective
controls. Do not infer a latency improvement from a trial where
delivery stopped.

## Results

The renewal span runs from one scan start through the next successful
renewal, including actual scheduling delay. The stored deadline is
based on scan start. The longest span may include post-offer time.
ACK/s is the minimum scored stage rate. Mean age uses successful
ACK responses during scored windows and omits drain.

| Trial | HTTP p99 max ms | Peak pending | Age ms | ACK/s | Longest scan s | Renewal span s |
|---|---:|---:|---:|---:|---:|---:|
| Normal A | 323.1 | 27,544 | 356 | 7,534.3 | 39.98 | 100.00 |
| Low A | 131.3 | 297,146 | 807 | 732.1 | 80.34 | 126.29 |
| Low B | 467.7 | 24,529 | 372 | 8,129.5 | 36.89 | 94.21 |
| Normal B | 552.0 | 37,278 | 474 | 8,158.7 | 33.31 | 92.66 |

Reject the change. Neither low trial met the service checks. The
first missed ACK rate, peak pending and age by large margins. The
second grew pending in stage one and also missed renewal. The
lower worst-stage HTTP p99 in both pairs does not establish higher
capacity. Every trial completed all six stages with 40 scored
observations each, no HTTP errors and no slow dispatch. All four
reconciled 2,523,136 records, ACKs and SQL receipts and 5,046,272
units including seed. Normal A and Low A reported 93 and 74 duplicate
SQL inputs respectively. Both B trials reported none.

## When renewal failed

| Trial | Previous scan s | Wait s | Next scan s | Both scans without wait s | Finish relative to last offer end s |
|---|---:|---:|---:|---:|---:|
| Normal A | 30.05 | 29.97 | 39.98 | 70.03 | +6.10 |
| Low A | 15.92 | 30.03 | 80.34 | 96.26 | −65.82 |
| Low B | 27.29 | 30.03 | 36.89 | 64.18 | +11.70 |
| Normal B | 29.32 | 30.03 | 33.31 | 62.63 | +13.38 |

Both B trials missed renewal only after delivery had drained.
In Normal A the expired interval overlapped the end of stage six.
In Low A even removing the entire pause would leave the observed
pair over budget. Moving a scan changes its overlap with other work,
so subtracting the pause cannot predict actual performance.

In Normal A three scored samples during expiry had the same ACK
count (2,487,390). Low A had 37 such samples from 12.002 to 48.035 s
of stage five. Commits advanced from 1,802,232 to 2,097,112 while
ACKs stayed at 1,799,966. Writes continued during the delivery halt.

## Queue evidence

Count storage samples in scored windows. Inside means within a
completed periodic scan. Outside means between completed scans
or before the earliest possible start of the next one. Waiting
counts snapshots with any waiting reader, across priorities.

| Trial | Waiting inside | Waiting outside | Low active inside | Low waiting inside |
|---|---:|---:|---:|---:|
| Normal A | 9/371 | 4/580 | 0 | 0 |
| Low A | 17/487 | 5/461 | 97 | 2 |
| Low B | 9/385 | 5/566 | 137 | 0 |
| Normal B | 10/383 | 8/564 | 0 | 0 |

The low setting reached the storage process. It had no observed
active or waiting low reads outside the scan windows in scored
time. The [storage lock](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/storageserver.actor.cpp#L1432-L1436)
uses read type. For non-fetch reads the
[engine](https://github.com/apple/foundationdb/blob/3ce230b69616/fdbserver/KeyValueStoreRocksDB.actor.cpp#L2563-L2580)
still shares its read semaphore.

The slow Low A pass ran from 169.692 to 250.030 s relative to
first offer. From 182.985 to 237.992 s the 11 RocksDB intervals
reported a combined 759,556 iterator bytes, under 89,000 each.
The adjacent intervals had 53,073,310 and 70,120,769 bytes.
None of 218 storage samples in the quiet interval showed active
or waiting low reads, though ordinary waiters reached 122. These
are samples, not a trace of every request. The data cannot tell
whether the verifier stopped submitting work or stalled elsewhere.
Capture client-side page and transaction times around a recurrence.

Data (`raw/audit-low-local.jsonl`) extends the block cache format.
Passes are start and end microseconds relative to first offer. Safe
is the first possible subsequent start after the final observed pass.
Stats rows give relative microseconds, total active and waiting reads,
low active and waiting, normal active and waiting. Samples rows give
inside flag, snapshot count, waiting count and maximum queue, low
active count, low waiting count and maximum, normal waiting count
and maximum, writer head sample count and count at least 128.
Details gives those last two counts per stage. CPU rows give relative
microseconds, TCP opens, retransmits, cgroup CPU microseconds, periods,
throttled periods and process ticks for storage, the two gateways,
writer, subscriber and transaction process.
