# Repeated gateway stalls on the gated subscriber

## Incident

In the [shifted audit trial](AUDIT_LOAD.md), shiftB had 30 one-second
delivery reporting intervals with a Pull or ACK taking at least one
second through response headers. The first ended at 48.708 seconds
relative to the first load start, the last at 106.709 seconds. The
second gateway used little CPU during part of this period while the
first kept working. We did not establish which peer or operation
caused the initial delay. No fault was injected in this trial.

The SQL callback processed 1,229,111 events including 311 duplicates.
Successful ACK replies covered only 1,228,768 out of 1,228,800 offered
events. The final FDB and SQL audits still reconciled all expected
events, original positions and units. Do not estimate ACK age from
this incomplete sample. A timeout can follow a committed transaction.

## Backoff at ae97bd4

The [one-second header timeout](PULL_STALL.md) previously combined
with a fixed one-second cooldown. A persistent failure could repeatedly
occupy the shared Pull slot. For the gated subscriber only, double
the cooldown on consecutive transport failures of a peer from one
second through two, four and eight seconds. Allow one normal request
to try the peer after expiry. Concurrent calls can use another peer.
The next transport success clears the delay, including a valid HTTP
response with an application error. Caller cancellation during a
failed probe restores the expired cooldown. Do not replay any operation
in the transport. The subscriber owns retries.

Each client tracks its own peers. A healthy peer may wait up to eight
seconds after a failure to become eligible, then waits for traffic.
When every peer is cooling down or being tested, a new call can fail
without reaching a peer. A recovered gateway can still receive a Pull
or ACK whose reply is lost. Keep grant expiry, stale generation
rejection and SQL deduplication. Ungated transports retain the
one-second cooldown without limiting concurrent recovery attempts.

TestGatewayPeersRepeatedTimeout uses Go virtual time, a 5 ms interval
after each call, one peer that times out after one second and an
immediate healthy peer. Over one minute the old path attempted the
stalled peer 30 times and reached the healthy peer 5,970 times. The
new path did so 9 and 10,191 times. The tests also cover concurrent
ACKs during recovery, cancellation, successful reset and an ungated
peer with a long call in flight.

## Disposable process suspension

Use the [audit load setup](AUDIT_LOAD.md) with a 40-second startup,
original iterator settings and no hint, once at cd1c8ad and once
with the backoff at ae97bd4. Run the stamped race tests on both
engines and include GatewayPeers.* in the test selector. In a
temporary copy of stamped.sh, inside the private disposable container
only, insert this before the capacity role starts. The PID belongs
to the second gateway started by the same shell.

```sh
(
  sleep 35
  kill -STOP "${gateways[1]}"
  echo "FREEZE $(date +%s%3N)"
  sleep 60
  kill -CONT "${gateways[1]}"
  echo "THAW $(date +%s%3N)"
) &
```

Require fewer one-second intervals containing a Pull or ACK of at
least one second, lower peak pending, restored gateway processing
and full reconciliation. The clock starts at the first offer. Both
process pauses began 34.69 seconds in and lasted 60.00 seconds.
Across samples between seconds 35 and 94 the second gateway CPU
counter held at 614 ticks in hang and 889 in breaker, then advanced
to 1,455 and 2,012 by exit. The first gateway continued throughout.

| Run | Slow intervals | Pull / ACK intervals | Peak pending | Duplicate events | First drain s | ACK/s by stage |
|---|---:|---|---:|---:|---:|---|
| hang | 30 | 30 / 11 | 39037 | 243 | 8.05 | 8090 / 8035 / 8186 |
| breaker | 9 | 2 / 7 | 5331 | 177 | 5.31 | 8148 / 8154 / 8170 |

A tick can include both operations. Peak pending fell 86% in this
single pair. In hang the peak came 10.50 seconds after resumption.
Some prior calls may have left active grants. The trace cannot
identify all such grants. The original missed rate and backlog
checks in stages one and two. The change passed the rate thresholds
but still had rising pending in stage one. Retain the bounded
recovery change for fault isolation. No capacity gain is established.

Both trials and the incident had zero HTTP command errors and
reconciled 1,294,336 events, ACKs and SQL receipts including seed,
2,588,672 units and zero lost, invalid or unconfirmed commands.
The 78 and 31 offered events absent from successful ACK responses
in hang and breaker respectively are still included in durable
progress. Duplicate SQL deliveries were checked by the original
receipt path. No cross-database atomicity is implied.

Data (`raw/peer-recovery-local.jsonl`) uses the [read path](READ_PATH.md)
format. frozen and thawed are milliseconds since the first stage,
or null without injection. peerCPU records relative milliseconds and
both cumulative gateway CPU counters at 100 Hz. slow records relative
tick milliseconds and peak Pull and ACK microseconds. Stage success
holds successful grants and event count. duplicates lists repeated
events per affected batch. progress gives stage milliseconds and
committed, acknowledged and pending totals, including drain samples.

## Keep the recovery check out of Pull and ACK

The breaker trial still sent seven slow ACKs and two slow Pulls in
separate reporting intervals. After the cooldown, let the next caller
start a single asynchronous GET of the private gateway's /readyz with
a one-second deadline and continue looking for a healthy peer. The
check sends no application payload, grant or request headers. Another
timeout or a non-200 response doubles the cooldown up to eight seconds.
A 200 only proves HTTP liveness. It does not check FDB. Reserve the
first real RPC for one caller and retain the accumulated delay until
that RPC receives response headers. A transport error can still leave
the operation's outcome unknown. No RPC is replayed by the transport.

Recovery is demand driven. When all gateways are suspended, calls can
fail immediately even as they start checks. The subscriber must retry.
In TestGatewayPeersRepeatedTimeout the virtual minute now produces
one failed Pull, eight failed background checks and 11,799 healthy
calls. TestGatewayPeersAllUnavailable exercises simultaneous failure
and independent recovery. Clients without the Pull gate are unchanged.

Repeat the same process suspension with breaker, readyA, readyB and
breakerB in that order, reusing the first breaker observation above.
Pair by letter. Require fewer slow reporting intervals and fewer SQL
callbacks containing duplicates in both pairs, renewed audits, final
reconciliation and renewed activity on the resumed peer. Report
pending separately. For the mean use the most recent progress sample
at or before each whole second from 35 through 94, including drains.

| Run | Slow intervals | Duplicate batches / events | Mean pending during pause | Peak overall | Min ACK/s | Missing ACK observations | Max renewal bound s |
|---|---:|---:|---:|---:|---:|---:|---:|
| breaker | 9 | 6 / 177 | 1903 | 5331 | 8148 | 31 | 44.38 |
| readyA | 1 | 0 / 0 | 1216 | 4468 | 8163 | 0 | 46.76 |
| readyB | 1 | 0 / 0 | 1220 | 4279 | 8171 | 46 | 51.89 |
| breakerB | 9 | 2 / 46 | 1639 | 7197 | 8026 | 0 | 46.19 |

All samples used for the means were at most 998 ms old. The first
gateway continued processing in all four runs. The second gateway
CPU counters held at 889, 891, 614 and 886 ticks during the pause
and finished at 2012, 1604, 1643 and 2057 respectively. In readyB
the same interval included both a slow Pull and a slow ACK. One
ACK response was missing for 46 events. Do not infer that all
responses arrived from the absence of duplicate deliveries.

Both ready runs passed the three rate and backlog checks. breakerB
missed the second ACK rate and grew pending in stage three. All four
reconciled 1,294,336 events, ACKs and receipts and 2,588,672 units,
with zero command errors, lost, invalid or unconfirmed events. Each
renewal bound sums consecutive completed scans and 30 seconds.
It is a lower bound and cannot rule out unobserved scheduling delays.

Keep the asynchronous check for fault isolation. Mean pending during
the pause fell 36% and 26%. This does not establish more sustained
capacity or a universal tail improvement. In pair B final HTTP p99
rose from 82.37 to 96.55 ms and the second drain took 4.67 seconds.
