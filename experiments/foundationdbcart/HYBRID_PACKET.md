# One transaction per bounded packet

The earlier queued groups held one dispatcher per shard while FDB
committed. The new Connect packets already collect eight independent
requests before transmission. Try one transaction on the receiving
Gateway for a packet of distinct carts in the same database. Do not
add a shared queue. Different packets can be in flight concurrently.
Keep all stream and idempotency reads, and all event positions,
inside FDB. Compute each key and token with its own log shard.
Never span cells. The number of storage transactions should fall
without adding another batching delay.

Validate every member and use the existing width, size, event count
and distinct-stream checks. A packet containing duplicate streams,
invalid members or excess data must take the independent path.
Preserve the existing fallback when staging a stale proposal. An
unknown commit requires resolving each command ID. A conflict on
one cart can retry the entire transaction, increasing tail latency
and coupling hot and cold streams. Keep a bounded width. For timing
compare the full transaction duration experienced by each member.
Do not count one shared commit as eight physical transactions.

Compare in both orders against independent writes over the same
Connect packets. Keep the small directory, layout, shard count,
delivery, CPU limits and workload fixed. Check replay across Gateways,
different shard tokens sharing one commit version, same-stream
conflicts, malformed inputs and the final SQL and ACK checks.
Reject a gain confined to initial blocks or a growing ACK backlog.

Use [the vector settings](HYBRID_VECTOR.md) with the same two
Gateway processes. Set the packet flag only on the Gateway path
through the local runner. Both arms share the Connect request.

```sh
export HYBRID_VECTOR=1 HYBRID_SMALL_HEAD=1 HYBRID_DURATION=medium
for mode in 1 0 0 1; do
  HYBRID_PACKET=$mode ../../bin/fleet-lock bash hybrid.sh
done
```

For each append, report the group's complete read, staging and commit
intervals, weighted by members. The CPU attempts field counts affected
commands, including every member on retry. VECTOR counts requests,
not storage commits. These trials require IDs on each command, one
event per decision and an independent writer for each of 256 carts.
They do not establish behavior under frequent conflicts on a hot cart.
An ordinal is transaction-wide. The token still carries its own
shard and source, including on replay from the opposite Gateway.

| Run | Shared commit | Width | Creates/s | Appends/s | Late/s | ACK/s | p95 ms | p99 ms | CPU µs | Last lag |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| A (`raw/hybrid-packet-a.txt`) | yes | 7.93 | 8,211 | 25,473 | 24,155 | 25,369 | 19.35 | 30.34 | 138.8 | 709 |
| B (`raw/hybrid-packet-b.txt`) | no | 7.92 | 8,062 | 21,380 | 20,084 | 21,354 | 22.93 | 37.20 | 186.4 | 28 |
| C (`raw/hybrid-packet-c.txt`) | no | 7.91 | 7,938 | 21,320 | 20,248 | 21,294 | 23.01 | 38.57 | 185.1 | 6 |
| D (`raw/hybrid-packet-d.txt`) | yes | 7.93 | 7,532 | 24,863 | 23,329 | 24,817 | 19.51 | 26.20 | 142.0 | 97 |

All four runs passed SQL, ACK, history and log checks on 294,912
decisions per run without retries. Shared commits improved pooled
append throughput from 21,350 to 25,165/s (+17.9%) and reduced
cgroup CPU per append from 185.7 to 140.4 microseconds. The last
four blocks improved in both orders and the highest block p95 and
p99 fell. Creation throughput was mixed. Final lag rose but drained
and the last block did not have the largest backlog in either shared
run. Each append interval was only about ten seconds. Continue with
a longer hold before drawing conclusions about sustained operation.
