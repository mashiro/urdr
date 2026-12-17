# Two concurrent Pull requests

At f8baecc, repeat [the overlap trial](PULL_OVERLAP.md) on the same
local Docker host. Keep two subscriber workers, two gateways, 64
shards, the direct writer and 8,192 first writes/s. Use the old
overlapB result to start. Each subsequent trial starts with a fresh
database. For twoslot change only the capacity of the buffered
channel in newPullGate from one to two in a temporary build. Keep
the peer timeout, recovery policy, alternating transport and
sampler. For paired also use [the subscriber hint](ACK_VISITS.md).
After acquiring a slot atomically fetch and increment a subscriber
client counter starting at zero. Send its old value modulo 64 as
X-Urdr-Turn. Only in this stamped 64-shard fixture, start Pull at
that shard if the header contains a valid index. Keep every fallback
and conflict read. The hint cannot prevent two Pulls from reaching
the same lane.

For each variant compare two trials with the one-slot runs immediately
before and after. Require both trials to meet all original gates,
including progress trend and renewal. Require lower pooled mean
same-shard gap and age, and at most a 10% increase in peak pending
and last HTTP p99 across arm maxima. Count sampled conflicts separately.
Use the race detector on both engines. The temporary gate test holds
two Pulls in flight, cancels a third and allows an ACK to pass before
releasing a slot for the next Pull. With hints, check start indices
0, 1 and 2 for admitted calls and no header on ACK. Repeat the
two-gateway fallback test and the stalled grant recovery test.

All durations are milliseconds. Wait measures slot acquisition.
Pull and age use [successful visits](ACK_VISITS.md). Distance is
the last stage p95 number of grants between ACKs on the same shard.
Conflicts are the last cumulative FDB status sample, covering all
transactions including warmup and startup. They do not identify
which operations retried or include the entire drain.

| Trial | Wait | Pull | Gap | Age | Distance | Conflicts | Peak pending | Last HTTP p99 | Growing stages |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| overlapB | 0.465 | 4.26 | 262 | 163 | 80 | 47 | 3325 | 63.88 | none |
| twoslotA | <0.001 | 3.66 | 242 | 170 | 104 | 239 | 4678 | 309.79 | 1, 3 |
| twoslotB | <0.001 | 4.35 | 286 | 237 | 103 | 242 | 6487 | 402.70 | none |
| oneslotB | 0.625 | 4.96 | 299 | 213 | 79 | 53 | 6753 | 168.01 | 2 |
| pairedA | <0.001 | 3.54 | 237 | 134 | 65 | 47 | 4010 | 60.47 | none |
| pairedB | <0.001 | 3.91 | 263 | 171 | 65 | 49 | 4641 | 361.60 | 1 |
| oneslotC | 0.798 | 5.89 | 349 | 242 | 78 | 65 | 6194 | 124.18 | none |

Reject both variants. With two slots alone pooled Pull fell from
4.590 to 3.977 ms and gap from 279 to 262 ms, but age increased
from 188 to 203 ms. Conflicts increased in both runs. With hints
the pooled gap fell from 322 to 249 ms and age from 228 to 153 ms
against the second set of controls. Yet pairedB failed the first
stage trend and its final p99 more than doubled the control maximum.
Keep one slot. The controls also varied, and oneslotB failed a trend
check. This does not establish an increase in sustained capacity.

## Why a shorter mean gap can still give older events

Pool all scored gaps T across shards in one run. The estimated
wait at a random time is sum(T²)/(2 sum(T)). This equals half
the mean gap plus the population variance divided by twice the
mean gap. The second term measures the cost of irregular spacing
under this model. It mixes changes in service rate with changes
in the order in which shards are served. It is not a measured
per-event decomposition.

| Trial | Half mean ms | Irregular spacing ms | Estimated wait ms |
|---|---:|---:|---:|
| overlapB | 131.01 | 27.13 | 158.14 |
| twoslotA | 120.98 | 44.11 | 165.09 |
| twoslotB | 142.99 | 85.50 | 228.49 |
| oneslotB | 149.41 | 57.03 | 206.44 |
| pairedA | 118.68 | 10.26 | 128.94 |
| pairedB | 131.37 | 32.38 | 163.75 |
| oneslotC | 174.45 | 60.24 | 234.69 |

In twoslotA the estimated cost of irregular spacing more than
offset the shorter mean gap compared with overlapB. In both paired
runs the p95 grant distance was 65 in all three stages. Still, in
pairedB the p95 wall time between same-shard ACKs increased from
300 to 849 ms from stage one to three.

## Client admission

Use [the 104 selected calls](WRITE_TIMING.md) in stage three.
In pairedB the mean time to headers was 259.33 ms. It included
223.88 ms to acquire an HTTP connection after dispatch, 18.93 ms
through the head read and 14.27 ms in commit. In pairedA the
corresponding times were 76.09, 35.53, 19.77 and 19.06 ms.
All 2,560 samples in the third scored ten-second window of the
last stage averaged 95.78 ms acquiring a connection in pairedB
versus 2.75 ms in pairedA. The corresponding handler means were
16.82 and 7.24 ms. The 192-connection pool can amplify a slowdown.
The acquisition time includes scheduling. These aggregates cannot
identify what first occupied the connections. Merely increasing
the pool previously failed the [comparison](WRITE_TIMING.md).

## Integrity and data

Every run reconciled 1,294,336 events, ACKs and receipts, 2,588,672
units and all 1,228,800 unseeded visit observations. All 120 scored
progress samples per run were present. No HTTP errors, duplicate
receipts or unconfirmed writes occurred. The longest adjacent audit
sum including the pause was 62.96 seconds, below 90.

Trial rows (`raw/pull-slots-local.jsonl`) extend the overlap format.
The first row repeats overlapB with the additional observations.
The conflicted array gives FDB status counters at offsets 10, 30
and 49 seconds of each stage. Each phases row gives the number of
one-second DELIVERY reports, gate acquisitions and summed wait in
microseconds, then transport calls for Pull and summed transport time
in microseconds. Use report timestamps after second 11 through 50
inclusive (39 per stage). Counts include idle probes. Use visits.gap
count and sum with visits.squares for the wait estimate. In oneslotC
one storage snapshot had no writer sample within three milliseconds.

See [the acquisition timeline](OFFER_TIMELINE.md) for writer activity around connection delays.
