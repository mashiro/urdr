# Paired Spot measurement registered before launch

Revision 9a090f8 with the first two rates set to 512/s and shorter time limits in a private copy.
One SkyPilot three-host c7i.xlarge Spot launch, no region or zone constraints.
The placement and order are fixed. All three retain transaction, log,
coordinator and host telemetry. Rank 1 has Storage, App, Gateway, proxy,
PostgreSQL, audit and subscriber. Rank 2 has Storage, k6 and otelop.
Only B adds Storage on rank 0. Double SSD and three logs in both.

First B then A at 512/s, each independently seeded with 65,536 and audited.
Then BA ascending 256/512/1024/2048 and AB descending the predeclared
boundary rule from capacity.py, time permitting. Preserve the other side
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
20 minutes through work, 3 for export and 5 for removal from one clock.
The audited earlythree and earlytwo phase logs are saved separately before
a sweep. The original single receiver is drained and exported at the end.
The Docker root filesystem and process namespace are container-scoped.
The 28 minute upper estimate includes $0.18844 new plus $0.011433 spent.
The current hourly quote per host is $0.0212 excluding allowances.
Tue Dec 15 02:27:09 UTC 2026
