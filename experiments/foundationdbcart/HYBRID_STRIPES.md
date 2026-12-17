# Scheduling compatible head reads

The [shared head screen](HYBRID_CACHED_HEAD.md) saved reads on
60% of appends and increased worst p99 in both orders. Try four
independent bounded packet queues per child. Select one using
the previous database version modulo four. Cold entries use queue
zero. Keep the same eight-member limit and 250 microsecond timer.
Collisions only mix arrivals. Eligibility and conflict checks are
unchanged. Requests for one stream can already race across processes
and must pass the same version check.

Use HYBRID_STRIPES=1 on top of HYBRID_HEAD_CACHE=1. Compare the
same eight-block binary case against the single queue. Reject if
higher hit rates cost enough packet fill to reduce wall throughput,
or if tail latency regresses. Check packet count, attempts and
ACK progress. Keep SQL, replay and FDB gates.

## Eight-block results

Packet counts include initial writes. The remaining metrics cover
the 262,144 appends. Read, commit and worst block percentiles are
in ms.

| Queues | Packets | Cached | Appends/s | ACK/s | Read | Commit | Extra attempts | p95 | p99 | Peak lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 4 (`raw/hybrid-model-medium-binary-striped.txt`) | 46,685 | 209,161 | 30,637 | 30,636 | 0.68 | 5.46 | 1,094 | 20.86 | 39.03 | 1,758 |
| 1 (`raw/hybrid-model-medium-binary-onequeue.txt`) | 40,923 | 155,658 | 31,868 | 31,869 | 1.04 | 5.10 | 636 | 18.43 | 30.53 | 15 |

Both passed SQL, replay, log and ACK checks. Reject the four queues.
The hit rate rose from 59.4% to 79.8% but dispatches rose 14.1%,
commit time increased and throughput fell 3.9%. Both arms ended
with three pending events before drain. The ordering here is a
single screening pair.
