# Paired storage observation at 512/s

Use cd04ed4 with the two independent early blocks at 512/s in the private copy. No change to acceptance criteria.
The placement and order are fixed. All three retain transaction, log,
coordinator and host telemetry. Rank 1 has Storage, App, Gateway, proxy,
PostgreSQL, audit and subscriber. Rank 2 has Storage, k6 and otelop.
Only B adds Storage on rank 0. Double SSD and three logs in both.

First B then A at 512/s, each independently seeded with 65,536 and audited.
Continue after a placement rejection when the existing stop barrier permits.
Use only actual sampled real-key owners, current healthy idle placement
and fresh per-owner read and mutation increases. Never substitute older runs.
Use the single receiver's unchanged native DB for both configurations,
distinguishing services by phase and k6 and hosts by the stage time intervals.
Capture on controlled interruption and exclude a missing or unclosed DB.

Hypothesis: the extra owner improves the end-to-end repeated boundary.
Use the original CAPACITY.md thresholds. Warm for 10 s then score 40 s
and four bins. Divide in-window successes by 40. No misses, dispatch
limitation or errors, at least 99% of target, p99 below 1 s, complete
non-growing backlog and settled drain within 30 s. Check full durable
outcomes, SQL and ACK counts. Require both orders to improve and at
least 15% more goodput at the higher boundary in both pairs beyond
repeat spread with control p95 and p99 max/min <=1.2. No capacity ratio for a common floor, failed placement or missing repeats.

One automatic c7i.xlarge Spot group, 3 x 50 GB medium, Ubuntu 24.04.
Work 1,320 s, capture 180 s and teardown 300 s from the launch request.
At 244 s launch, 6 x 40 s preparation, 6 x 48 s minimum placement and
14 x 50 s minimum load including both common windows, the full program
needs 1,472 s before audits or control. Prioritize the pair and close
the receiver before any further workload. Do not launch a second group.

17 terminated rows cost 0.1433965 compute plus 0.0669833 allowance over
24 h. The four prior groups account for 0.036212 of that. At 0.0212 per
node-hour and 0.02 per node-hour allowance, 30 minutes costs 0.0618.
Recheck auto placement after launch. If the selected price exceeds 0.09
or remains unknown, stop work by minute 16 for removal by minute 24.
At 0.1146 maximum catalog price this costs at most 0.16152 plus prior
groups for 0.197732. Excludes tax, transfer and unreported costs.
Tue Dec 15 02:59:54 UTC 2026
