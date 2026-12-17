# Audit renewal during delivery

A [previous run](FIRST_OUTCOME.md) had two consecutive scans taking
26.141 and 33.901 seconds. A 30 second pause between them pushed
renewal beyond the first scan's deadline. The previous scheduling
correction only shortened the pause for scans over 30 seconds.

TestStampedAckDuringRenewal replays these durations with a controlled
clock and real FDB. The second scan is modeled by withholding renewal.
Issue a grant 100 ms before its expected completion and try to ACK it
before publishing that scan. The old schedule returned data loss at
90.04125 s even with plenty of time left on the grant. With the new
schedule the ACK succeeds at 78.900686 s. An ACK on another grant at
exactly 90 s still fails. A successful audit then permits the same
ACK without reacquiring a grant.

Reserve half the existing 90 second lifetime for the following pass.
After a successful audit wait the smaller of 30 seconds and the time
left until 45 seconds after the start, with zero as the minimum.
The renewal itself still requires a complete pass and uses the
original scan start. A failed audit, missing proof or stale deadline
still stops progress. This cannot protect against two consecutive
scans longer than 45 seconds. The auditor may now run continuously
on a large domain.

## Live comparison

Use the [control setup](FLOW_YIELD.md) at 0af3d55, layout 7, including
client and server probes. Apply [the ACK probe](raw/ack-fence.patch)
with `patch -p1 -F0` before building the two delivery gateways. This
records an audit rejection inside the ACK transaction. A transaction
attempt is not proof of a client-visible failure. Keep the original
storage and transaction processes and 192 HTTP connections. Change
only the auditor's auditDelay for Half. Run the stamped race suite on
RocksDB before load. Run original A, half A, half B and original B,
each on a fresh database with six stages of 8,192 offers/s.

Compare each Half run with its adjacent control. Require a smaller
maximum renewal span in each pair, all spans below 90 s, zero ACK
audit rejections and no duplicate projection inputs in Half. Check
load qualification separately, including growing backlog, ACK and
HTTP rates, slow dispatch, drain, final reconciliation and errors.
Use PASSCLOCK start through the following PASSCLOCK end. A fixed
30 second pause estimate would overstate the actual delays. Compare
each observed pause to the schedule including the scans before load.
Report time in completed passes overlapping the offer interval,
including warmup and between-stage gaps.

## Results

Durations are in seconds. The first three durations are the scans and
pause comprising the longest observed span. The last two columns give
the number of rejected ACK attempts and duplicate projection inputs.

| Run | First | Pause | Next | Span | Live scan time | Rejected | Duplicates |
|---|---:|---:|---:|---:|---:|---:|---:|
| Original A | 29.32 | 30.00 | 37.90 | 97.22 | 102.31 | 1 | 83 |
| Half A | 24.27 | 20.74 | 35.06 | 80.06 | 119.09 | 0 | 0 |
| Half B | 27.51 | 17.49 | 30.27 | 75.27 | 109.30 | 0 | 0 |
| Original B | 35.23 | 24.77 | 30.98 | 90.99 | 110.86 | 1 | 52 |

Original A rejected shard 26, checkpoint 38,403 through 38,486,
6.18 ms after the previous pass start plus 90 s. The grant still
had 9.99 s left. No successful visit was logged for 7.24 s across
all shards. The next successful visit to shard 26 covered 83 events
10.28 s after rejection. Original B rejected shard 37, checkpoint
37,700 through 37,752, 0.75 ms after the estimated deadline with
10.00 s remaining. Its next successful visit on that shard covered
52 events 10.27 s later. The pass clock surrounds the actual audit
so the deadline offsets are estimates. In each run SQL reported
the same duplicate count as the rejected batch size immediately
before the corresponding visit. The SQL duplicate line carries no
identifiers. Final receipt counts and quantities showed no double
application.

Adopt the shorter wait for renewal in the stamped experiment. The
first pair spent almost 17 more seconds auditing during offers.
Do not infer an increase in sustainable throughput.

| Run | Min HTTP/s | Min ACK/s | Worst HTTP p99 ms | HTTP errors | Peak pending | Max drain s | Growing stages |
|---|---:|---:|---:|---:|---:|---:|---|
| Original A | 7174.53 | 7045.40 | 3249.73 | 36,359 | 34,457 | 7.79 | none |
| Half A | 8178.33 | 8152.56 | 387.10 | 0 | 32,908 | 0.26 | none |
| Half B | 8182.28 | 8167.41 | 212.77 | 0 | 26,512 | 0.42 | 3 |
| Original B | 1714.45 | 5494.40 | 3074.54 | 248,464 | 10,976 | 10.51 | none |

Only Half A passed all service checks. Half B grew pending in
stage three, ending at 150.74 s. The first audit to change the
pause finished at 187.43 s. Both Half runs reconciled all
2,523,136 events including seed, SQL receipts, 5,046,272 units
and ACKs with no slow dispatches. The originals failed and
skipped the additional frozen scan. Of the HTTP errors in A,
15,960 had durable results and 20,399 were missing. B had
139,790 and 108,674 respectively. The originals reconciled
2,502,737 and 2,414,462 durable events with ACKs and SQL receipts.
Neither lost a confirmed success. The lower peak pending in B
coincided with many missing writes.

## Separate HTTP overload from expiry

Original B had all its HTTP errors in stage five. The rejected
ACK came after the last scheduled offer of stage six. In original
A the first sampled connection wait over one second was scheduled
4.83 s before rejection. It lasted 1.11 s. The first invalid
sample was scheduled 4.60 s before rejection. In the final ten
seconds 1,138 of 2,560 samples lacked valid timing. Among the
remaining 1,422 the mean connection wait was 1,467 ms and the
mean handler time was 24 ms. No timing is imputed to failed calls.
The client timeout was three seconds. TCP opens increased from
1,245 to 19,239 in about ten seconds across the shared network
namespace. This cannot establish which calls timed out or how
the initial queue formed. Fixing expiry alone cannot explain away
this overload.

Trial rows (`raw/renewal-local.jsonl`) follow the previous summary
format. Passes give start and end in microseconds relative to the
first offer. Fence gives relative ACK audit rejection time, shard,
previous checkpoint, end and relative grant expiry. Grants gives
the preceding and following successful visits and next visit on the
same shard, each with relative completion, shard, count, summed age,
Pull, SQL handler and ACK times in microseconds. The acked field
sums unseeded successful visits. Final includes seed.

Connection rows (`raw/renewal-waits.json`) cover the last ten seconds
of original A. Bins give relative time to rejection in us, valid count
and sums of dispatch, acquisition, total, handler, read,
commit and version in us.
First gives the first invalid sample and the first waits over one and
two seconds in [FLOW order](OFFER_TIMELINE.md), with schedule relative
to rejection. CPU gives relative us, TCP opens and retransmissions,
CPU use in us, periods and throttled periods.

For each run firstOver500 and peakWait are the first sampled
acquisition over 500 ms and the maximum valid acquisition in FLOW
order, with time relative to the first stage. Rejoin lines split by
HEADS and DELIVERY output at shutdown. Verify 12,800 samples and their
scheduled spacing in each stage. In original B the first over 500 ms
was scheduled at 204.312 s, between audits ending at 185.723 s and
starting at 215.723 s. Original A crossed that threshold during an
audit. Neither Half run crossed it. The controls show why timing
coincidence alone cannot attribute the HTTP queue to audit work.
