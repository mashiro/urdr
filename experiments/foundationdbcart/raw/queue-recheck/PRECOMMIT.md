# Paired Spot measurement registered before launch

Revision 7867ad0 plus bounded queue reads. Only earlythree and earlytwo at 512 per second.
One SkyPilot three-host c7i.xlarge Spot launch, no region or zone constraints.
The placement and order are fixed. All three retain transaction, log,
coordinator and host telemetry. Rank 1 has Storage, App, Gateway, proxy,
PostgreSQL, audit and subscriber. Rank 2 has Storage, k6 and otelop.
Only B adds Storage on rank 0. Double SSD and three logs in both.

First B then A at 512/s, each independently seeded with 65,536 and audited.
after a placement rejection when the existing stop barrier permits.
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
repeat spread with control p95 and p99 max/min <=1.2. No capacity ratio
for a common floor or failed admission, missing audits or missing repeats.
Check generator and shared-host headroom before attributing a bottleneck.
Clock starts at 1797301636.094954 UTC, the previous Ubuntu request.
Work through 02:49:16 UTC, snapshot by 02:52:16, removal by 02:57:16.
One replacement. Expected 214 s launch, 59 s setup + two times
(40 s startup and seeding, 48–96 s placement, 55 s load and audit, 48 s control)
= 655–751 s. No other blocks. No multiplication based on a single point.
Tue Dec 15 02:36:23 UTC 2026
