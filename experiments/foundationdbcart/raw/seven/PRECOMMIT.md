# Seven-host one-pass plan

Compare the deployment as a whole against 4c24f34. Three identical
FDB machines run transaction, log, coordinator and storage (double ssd-2).
Ranks 3–4 each run one Gateway using that FDB. Rank 5 keeps proxy,
writer, SQL, subscription and driver. Rank 6 keeps k6 and otelop.
Each host runs a Collector and sampler. Wait for both private HTTP
readiness checks before the proxy starts. The existing sysProxy rotates
per RPC and quarantines a failed transport. Verify both instance streams
and CPU in each interval. Expect less contention on the former shared
node and potentially later ACK growth. Additional RPC network latency,
different machines and FDB movement can offset any gain. This changes
both count and placement. No claim of isolation or a scaling multiplier.

Keep one unpinned AWS Spot group, seven c7i.xlarge nodes with 50 GB
medium disks, Ubuntu 24.04 and unchanged application and load binaries.
No additional submission. Use the 22 + 3 + 5 minute absolute budget.
Preflight showed no active groups. Twenty terminated groups totalled
USD 0.2057025 compute and 0.1088 allowance. At 0.0212 per node-hour plus
0.02 the 30-minute estimate is 0.1442. The catalog maximum of 0.1146
implies 0.4711 with extras, rolling estimate 0.7856025 below USD 3.
Estimates exclude unmetered transfers, taxes and failover overlap.

Use the identical 65,536 seed once and schedule 512/640/768/896/1024/1280
unique AddItem slots per second once each on the same database. Allow 10 s
warm-up and 40 s measurement per stage. Retain the previous window,
placement and full SQL/ACK audit criteria from ../ascent/PRECOMMIT.md.
The first three stable observations can qualify under the same rules.
Preserve overloaded stages separately. Report data movement and sampled
service and host evidence. No repeated rates, width crossover or tuning.
Tue Dec 15 04:28:37 UTC 2026
