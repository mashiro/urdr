# HTTP stream admission on the direct writer

The [overloaded control](READ_BURSTS.md) spent over 660 ms acquiring
a connection on selected calls before many client errors. Test if
using concurrent HTTP/2 streams on one connection removes this wait
at the same request concurrency. Only change the loopback traffic
between the local offer process and the generated AddItem handler.
Keep the HTTP/1.1 path for delivery, the direct FDB transaction,
all timers and the three 50-second stages offering 8,192/s.

Use 7ba6336 and the original [read measurement](READ_BURSTS.md)
patch with no head semaphore and the default engine commit interval.
In the disposable copy apply `patch -p1 -F0 <raw/offer-http2.patch`.
Build the offer driver and the instrumented system test from the
patched sources. Set PRIVATE_MUX=1 inside the test container only.
The driver requests cleartext HTTP/2 only, with one connection and
StrictMaxConcurrentRequests. The server advertises 192 streams.
TestMux verifies actual protocol negotiation and a timed request
with the race detector. Run the stamped race tests on both engines.

Order freeheadF, muxA, muxB, plainB, reusing the preceding freeheadF.
Require both new trials to qualify, lower final HTTP p99 and lower
mean time outside the handler for the 104 [selected calls](WRITE_TIMING.md)
in the final stage. Subtract dispatch and handler from total time to
headers. GotConn can precede HTTP/2 stream admission. Reject growth
over 10% in peak pending or mean age through ACK in either pair.
Export traces even on failure and preserve the exit code.

## Single connection

| Trial | HTTP errors including warmup | Stored without confirmation | Absent after error | SQL receipts incl. seed | Zero-success scored 10 s windows |
|---|---:|---:|---:|---:|---:|
| muxA | 982001 | 29099 | 952902 | 341434 | 4 |
| muxB | 999548 | 42933 | 956615 | 337721 | 5 |

Reject both. No confirmed write was lost. Final receipts, ACKs and
durable records matched in each trial. Across all six stages no
sample between 10 and 20 seconds found a writer head read in flight.
This includes about 5,000 samples per stage. Most of the offered
load did not reach storage during the stalls. The client and server
logs do not establish the internal cause of the stall. Exclude these
trials from sampled latency comparisons.

Failure data (`raw/offer-http2-failures.jsonl`) contains stage starts
in Unix milliseconds, original warmup, scored and ten-second windows,
error count, durable audit, receipts and units. Progress is stage ms,
committed, acknowledged and pending. Each group covers ten seconds
including warmup and reports head samples, nonzero samples and peak
active. Transport gives Unix ms, cumulative TCP opens and retransmits,
cgroup CPU microseconds, periods and throttled periods.

## Queue before reserving a stream

Apply [a second patch](raw/offer-permit.patch) with the same command
using its filename, after the HTTP/2 patch. The offer transport holds
one of 192 slots from before the inner RoundTrip until Body.Close or
transport error. Acquisition is part of the original three-second
client deadline. TestMuxPermit checks deadline expiry while queued,
closing twice and reuse after close. Run the driver tests three
times with the race detector.

Use the last [fixed-prefix control](READ_PATH.md) with the default
11-byte prefix, permitA, permitB and permitControl in that order.
Use the same acceptance criteria. Controls use the original HTTP/1.1
driver. All arms completed 1,294,336 confirmations, ACKs and SQL
receipts, 2,588,672 units and full visit observations. No command
errors or duplicates occurred.

| Run | Final HTTP p99 ms | Selected outside handler ms | Selected handler ms | Mean age ms | Peak pending | Minimum ACK/s |
|---|---:|---:|---:|---:|---:|---:|
| prefixControlB | 726.2 | 275.35 | 31.33 | 276.8 | 6655 | 8133.05 |
| permitA | 837.4 | 306.20 | 33.52 | 325.8 | 7125 | 7971.44 |
| permitB | 891.6 | 549.51 | 35.80 | 351.6 | 6904 | 8124.59 |
| permitControl | 106.6 | 75.55 | 33.71 | 246.4 | 6433 | 8149.52 |

Reject the transport change. The added bound avoided the catastrophic
stalls in these two runs, but both comparisons regressed on time
outside the handler, HTTP p99 and age. Both grew pending. The last
stage of permitA also missed both rate checks. Keep HTTP/1.1 in the
driver. This does not test remote TCP, TLS or the Gateway protocol.

Successful workload observations (`raw/offer-protocol-local.jsonl`)
use the fixed-prefix format. The plainB control is in the
fixed-prefix rows (`raw/fixed-prefix-local.jsonl`). Complete
confirmation does not imply passing the rate and backlog checks.
