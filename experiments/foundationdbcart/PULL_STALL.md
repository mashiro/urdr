# Subscriber stalls during repeated direct writes

Use the [192-connection driver and shard audit](SHARD_AUDIT.md)
and enable the [subscriber timers](DELIVERY_PHASES.md). The workload
still has 64 logical shards, two gateways, two workers and one shared
in-flight Pull slot. Use the same local images, host lock and load
criteria. Repeat on a fresh database each time.

```sh
../../bin/fleet-lock bash stamped.sh sql-test
../../bin/fleet-lock bash first-write.sh
export RATE=8192,8192,8192 FDB_SAMPLE=1 FDB_BOUNDED_OFFER=192
export FDB_RANGE_AUDIT=1 FDB_WHOLE_KEY=1 FDB_HEAD_PROBE=1
export FDB_EXACT_AUDIT=1 FDB_STAGED=1 FDB_SPLIT=1 FDB_STATEMENT=1
FDB_SHARD_READ=1 ../../bin/fleet-lock bash stamped.sh direct-built
```

## Observed interruption

At a627af7 the first stage of sweepBaseA reached 8,191.65 HTTP/s with
p99 of 47.60 ms. The ACK count stayed at 105,568 for the entire
40-second scored interval. The sampled backlog peaked at 361,125 and
reached 369,568 during drain. Both workers resumed without intervention
and the stage drained 20.91 seconds after the scheduled end. All three
stages ultimately reconciled 1,294,336 events, receipts and ACKs and
2,588,672 units. The first stage failed the load criteria.

The subscriber emitted 59 consecutive one-second ticks with no completed
work in any phase. The next tick at Unix millisecond 1797415824622
reported one Pull taking 60,011,315 µs through response headers and one
wait for the shared Pull slot taking 60,003,342 µs. The maximum SQL
and ACK times in that tick were 29,767 and 3,761 µs. During the stall
both projection connections were idle awaiting the client in a live
pg_stat_activity sample. The periodic FDB audit completed in 1.22 s
during the interruption. These observations identify the blocking
call and how it blocked the other worker. They do not isolate the
original delay within HTTP, the gateway or FDB.

## Bound the shared wait

Only the gated subscriber with multiple gateways gets a private
HTTP transport. Give each attempt one second for response headers
after sending the request and four seconds for the complete HTTP
call including the gate and response body. Both limits fit under
the existing ten-second grant lease. They also apply to ACKs on
this client. A slow response can now fail a call whose transaction
committed. Do not resend inside the transport. A header timeout
allows a subsequent request to try another peer. A lost response
may leave a committed grant unavailable until lease expiry plus
clock skew. Keep the original receipt deduplication, audited
positions and generation checks. This does not cancel a committed
transaction or guarantee that a slow backend has stopped processing.

TestStampedStalledPull uses two real HTTP gateways on one disposable
FDB, with the first withholding its response after committing a grant.
A second Pull waits on the shared slot and must receive another shard
from the other gateway. Commit that ACK and refuse early takeover.
Advance the gateway clock to lease plus skew, require the original
position under a new grant, reject the stale ACK and accept the new
one. With the old client the test failed its deadline check. With
the private transport it passed under the race detector on both
ssd and ssd-rocksdb-v1 in about one second each.

## Repeat under load

Local data (`raw/pull-stall-local.jsonl`) uses the delivery timing
format. Each stage also records the number of silent ticks and the
ticks containing the maximum Pull and slot wait, including warmup and
drain. Each tick contains Unix milliseconds followed by the four
flattened triples described in DELIVERY_PHASES.md. The phase means
below cover only the scored interval. All durations are milliseconds.
A dash indicates no completions.

| Run | Stage | Wait | Pull | SQL | ACK | ACK grants | Mean pending | ACK events/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| sweepBaseA | 1 | — | — | — | — | 0 | 201579 | 0 |
| sweepBaseA | 2 | 0.40 | 3.07 | 0.80 | 2.25 | 12073 | 1060 | 8187.58 |
| sweepBaseA | 3 | 0.51 | 3.51 | 0.98 | 2.53 | 10469 | 1177 | 8196.52 |
| sweepDeadlineA | 1 | 0.42 | 3.42 | 0.80 | 2.53 | 10951 | 1119 | 8205.00 |
| sweepDeadlineA | 2 | 0.49 | 3.66 | 0.97 | 2.64 | 10114 | 1223 | 8203.87 |
| sweepDeadlineA | 3 | 1.03 | 5.96 | 1.75 | 4.07 | 6126 | 2166 | 8160.42 |
| sweepDeadlineB | 1 | 0.39 | 3.22 | 0.73 | 2.39 | 11654 | 1018 | 8200.05 |
| sweepDeadlineB | 2 | 0.53 | 3.92 | 1.02 | 2.83 | 9447 | 1379 | 8190.36 |
| sweepDeadlineB | 3 | 1.02 | 5.53 | 1.57 | 3.66 | 6655 | 2214 | 8210.12 |

The two new trials had no silent ticks. Their longest Pulls were
139.06 and 139.32 ms. Neither naturally repeated the original delay,
so use the injected test for evidence of recovery. Both reconciled
all events, receipts, units and ACKs with zero HTTP errors, lost,
unconfirmed or invalid events. The largest adjacent scan durations
including the pause summed to 55.60 and 55.21 s. Only A passed the
full capacity checks. B failed the backlog trend in stage two.

At 6,126 ACK calls over 40 seconds, 64 calls take 418 ms on average.
If service rotated evenly through all shards with no stalls, the
average wait for the next visit would be roughly 209 ms or 1,712
events at this offer. The measured mean pending was 2,166. This
estimate assumes uniform arrivals and one successful ACK per call.
It excludes time processing a grant and does not prove fair rotation.
A larger SQL batch can maintain the ACK rate while lag still grows.

## Discarded parallel scan

Try two simultaneous Pulls. Let the subscriber choose the first probe
for each request, stepping by 17 modulo 64 across both gateways, using
an atomic counter starting at zero. Pass the preferred shard in a
private HTTP header. Keep the full fallback search and conflict checks.
Real HTTP interleaving tests on both engines forced simultaneous
starts against identical gateway cursors. With work in 0, 1 and 17
the first two responses had to select 0 and 17. The third had to find
1 despite starting at 34. No persistent routing or ownership changed.

Compare A with A and B with B. Require both runs to pass all load
checks, reduce third-stage mean pending and avoid any third-stage HTTP
p99 regression above 10%. The same two-worker split host and driver
were used. Counts of conflicts are sampled across FDB clients.

| Run | HTTP p99 ms by stage | Mean pending by stage | Conflicts by stage | Minimum ACK/s |
|---|---|---|---|---:|
| sweepDeadlineA | 44 / 55 / 86 | 1119 / 1223 / 2166 | 5 / 9 / 4 | 8160.42 |
| sweepSpreadA | 54 / 50 / 59 | 1364 / 1143 / 1064 | 8 / 4 / 5 | 8183.67 |
| sweepDeadlineB | 51 / 111 / 173 | 1018 / 1379 / 2214 | 7 / 11 / 6 | 8190.36 |
| sweepSpreadB | 52 / 436 / 85 | 908 / 1202 / 1544 | 24 / 12 / 3 | 8171.84 |

The final-stage pending count fell 51% and 30%. Peak wait to enter
Pull was below 0.2 ms in both parallel trials. Both fully reconciled
the original event, receipt, unit and ACK totals. SpreadA still failed
the first-stage backlog check (1,191.5, 1,297.7 and 1,704.6). SpreadB
passed, but its second stage had a large HTTP tail despite a lower mean
pending count. Removing the gate did not resolve the HTTP stalls.
The parallel routing change was removed. Retain the bounded single slot.

See [direct writer timing](WRITE_TIMING.md) for the HTTP tail breakdown.

See [peer recovery](PEER_RECOVERY.md) for the change after repeated stalls.
