# One live copier per shard

Use the [joined HTTP workload](HYBRID_JOINED.md) with a fresh database
per run. Four workers currently probe four counters and four lanes each.
They may choose the same free lane. Restrict each worker to one shard
and compare assigned, shared, shared, assigned with the same validation,
live SQL copy, grants and ACKs. A prior unresolved delivery error did
not establish contention as its cause. Do not infer resolution from
clean trials. Check pooled appends, late rate, ACK throughput, lag
and worst block p95 and p99 before considering a sustained run.

Assignment is local scheduling only. A process failure still requires
restart or a replacement worker to resume its shard. Another peer may
claim an expired grant and reject stale ACKs. A hot shard cannot borrow
idle workers for an active grant. Adding workers requires revisiting
the mapping. No keys, durable checkpoints or cell boundaries change.

Use the same exports as the joined comparison with HYBRID_JOINED=1.

```sh
for assigned in 1 0 0 1; do
  HYBRID_ASSIGNED=$assigned ../../bin/fleet-lock bash hybrid.sh
done
```

Rates use COPYTIME wall intervals 1–8 (including block boundaries)
and 5–8 for late throughput. Latencies are the worst per-block values.
Grants count successful nonempty pages during the append intervals.
Lag counts events outstanding at the last append boundary.

| Trial | Assigned | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | Grants | Lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-assigned-a.txt`) | yes | 21,223 | 19,755 | 21,219 | 24.48 | 50.43 | 1,796 | 60 |
| B (`raw/hybrid-assigned-b.txt`) | no | 20,892 | 19,595 | 20,857 | 22.03 | 33.36 | 1,212 | 449 |
| C (`raw/hybrid-assigned-c.txt`) | no | 21,918 | 21,064 | 21,900 | 19.87 | 27.86 | 1,276 | 219 |
| D (`raw/hybrid-assigned-d.txt`) | yes | 21,623 | 20,703 | 21,621 | 22.53 | 28.05 | 1,807 | 25 |

All four reconciled 294,912 events each with zero write retries.
Assigned workers pooled 21,421/s vs 21,393/s shared (+0.13%).
Late rates were 20,218/s and 20,303/s. The sign changed with order.
Peak lag fell to 245 and 83 from 1,094 and 1,182. Pull worker-seconds
fell from 67.6 to 56.9 across both runs, but acknowledged pages
rose from 2,488 to 3,603 and ACK worker-seconds from 16.8 to 24.7.
Smaller pages used up the savings. Keep shared discovery for further
throughput trials. The lease handoff test covers a replacement peer
and stale ACKs. These trials cannot explain the earlier delivery error.
