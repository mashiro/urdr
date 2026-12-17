# Connection limits and first-write cost near saturation

Can a larger HTTP pool absorb a burst, or does a smaller pool keep
the database responsive? Can cheaper first writes avoid the backlog?
Repeat [Quick](RAMP.md) with one change per run. Use the same gates,
45 ms storage interval, 1 GiB block cache, five CPU quota, 5 GiB VM
budget for the trial container, two FDB processes and single replica.
Only the direct HTTP AddItem path runs during load. Each new cart
receives one command. Defer subscription, SQL and verification until
after the last reply. No Gateway or distributed deployment is tested.

## Reproduction

Start from Quick with its instrumented driver and deferred checks.
Use a fresh database per run and keep the three-second timeout.

- For 512, apply [the driver patch](raw/offer512.patch) with
  `patch -p1 -F0` in the disposable timeline-instrumented copy.
  Allow 512 in the trial shell guard for FDB_BOUNDED_OFFER and set
  that variable to 512. TestOfferPool512 first saw 0 active limit
  and 128 idle. Run the driver tests with the race detector and
  rebuild. For 192 use the existing 192 setting. Both limits apply
  to active and idle connections per host.
- Short uses 320 and [layout 9](SHORT_KEYS.md) for every role.
  Fold uses 320 and [layout 8](FIRST_OUTCOME.md) for every role.
  Apply the respective patches to the instrumented copies. Check
  layout behavior and the range, tail, single-pass and ramp tests
  with the race detector. Run ordinary lease tests on the ordinary
  90-second build. Running them on the ten-minute diagnostic build
  initially failed AuditSchedule, AckDuringRenewal and Page. The
  ordinary suite and the separate diagnostic checks passed.
  Neither layout supplies a migration. Fold can move work to the
  next append, which this workload never issues.

## Results

The final two stages offer 10,240 and 12,288 commands/s. Score the
last 40 of each 50 seconds. Errors and slow dispatches below refer
to the final scored window. Timeouts contribute to HTTP percentiles.

| Trial | Earlier p99 ms | Final in-window/s | Final p99 ms | Errors | Slow dispatch |
|---|---:|---:|---:|---:|---:|
| Quick A | 17.50 | 12266.85 | 180.56 | 0 | 0 |
| Quick B | 20.80 | 8455.43 | 3078.68 | 144,732 | 34,497 |
| 512 | 48.95 | 8744.05 | 3117.52 | 129,818 | 69,016 |
| 192 | 22.03 | 10531.95 | 3014.77 | 63,740 | 8,957 |
| Short | 15.36 | 8254.20 | 3123.71 | 151,026 | 61,994 |
| Fold | 18.88 | 12285.53 | 220.91 | 0 | 0 |

Compare seconds 10 through 19 of the last stage before any missing
samples. Each row averages 3,840 scheduled samples, all valid. Wait
starts at dispatch and ends on connection acquisition. Head excludes
Version. Head and commit are parts of handler time. Times are ms.

| Trial | Wait | Handler | Head | Commit |
|---|---:|---:|---:|---:|
| Quick A | 49.19 | 15.48 | 7.20 | 6.58 |
| Quick B | 1.04 | 10.29 | 4.55 | 4.38 |
| 512 | 107.42 | 39.60 | 19.51 | 15.92 |
| 192 | 13.88 | 10.32 | 4.73 | 4.52 |
| Short | 96.94 | 13.48 | 6.47 | 5.53 |
| Fold | 5.66 | 11.73 | 4.94 | 5.24 |

At 512, both the read and commit took longer and the connection
queue still grew. At 192, limiting concurrency did not prevent
timeouts. Even Fold went from 5.66 ms mean acquisition in this
window to 67.47 ms in seconds 20 through 29. The same Quick settings
already produced very different runs. One observation per variant
cannot establish a winner or attribute the stalls to a single
engine operation. No variant met the 100 ms p99 gate. Keep defaults.

## Reconciliation

Include seeds and warmups. A client error can hide a durable write.
Check the two final ACK totals and SQL receipt count against confirmed
plus durable errors. SQL units are twice the receipt count.

| Trial | Confirmed | Durable after error | Missing after error | Receipts and ACKs |
|---|---:|---:|---:|---:|
| 512 | 2,393,318 | 52,322 | 77,496 | 2,445,640 |
| 192 | 2,459,396 | 31,958 | 31,782 | 2,491,354 |
| Short | 2,372,110 | 48,385 | 102,641 | 2,420,495 |
| Fold | 2,523,136 | 0 | 0 | 2,523,136 |

No confirmed command was lost. The first three runs failed the
incomplete workload check before the frozen scan. Fold also passed
the independent scan and verified 5,046,272 units. See the four
trial records (`raw/ramp-pressure.jsonl`) in the same format as
Quick (`raw/ramp-local.jsonl`).

## Combine Fold and Short

Test whether less key traffic on the four-mutation path avoids
Fold's temporary queue. Repeat Quick with 320 connections and fresh
layout 10 in all roles. Apply Fold first, then adapt the original
Short patch to expect layout 8 and use 10 for its new keys and
binding. From this directory, generate the second patch as follows.

```sh
sed -e '/^-/s/layoutID = 7/layoutID = 8/' -e '/^+/s/9/10/g' raw/short-keys.patch > /tmp/compact.patch
```

Apply with `patch -p1 -F0` in the disposable experiment copies.
The short key test first rejected Fold's counter prefix. Both race
suites above passed after the change. The same later-append cost and
incompatible layout restrictions apply.

| Target/s | In-window/s | p95 ms | p99 ms |
|---|---:|---:|---:|
| 4,096 | 4095.85 | 3.04 | 5.33 |
| 6,144 | 6143.78 | 3.77 | 9.70 |
| 8,192 | 8191.68 | 4.56 | 7.06 |
| 8,192 | 8191.58 | 4.95 | 8.56 |
| 10,240 | 10239.28 | 7.93 | 13.46 |
| 12,288 | 12166.43 | 257.03 | 391.70 |

At 12,288/s the mean handler fell from 14.98 to 12.76 ms and
samples taking at least 30 ms fell from 5,509 to 4,287 of 15,360.
The worst queues arrived later. Mean connection acquisition in
seconds 25–29 and 45–49 was 127.68 and 6.06 ms for Fold versus
8.83 and 110.91 ms combined. In those final five seconds the
combined handler averaged 22.55 ms including 9.89 ms for Head after
Version and 9.80 ms for commit. The last ten-second window ended
with 4,863 replies outstanding compared with 99 for Fold. All came
back successfully. Neither trial meets the latency gate. The
timing of queue growth varies too much to rank layouts from one
run each.

The combined record (`raw/ramp-compact.jsonl`) has no errors, slow
dispatch or sampled retries. Both final ACK counts, SQL receipts,
durable successes and the frozen scan agreed on 2,523,136 events
with 5,046,272 SQL units. No deployment change.
