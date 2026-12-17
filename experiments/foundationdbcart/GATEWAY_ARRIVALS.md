# Fixed arrivals through one or two gateways

**Keep the shared gateway for this local workload.** At the same
200 adds/s, splitting increased mean combined read time per add by
18.9% and 51.5% in the two orderings. Both Lookup and History means
rose in every pair. The earlier closed-loop read saving did not
reproduce here. The shared gateway still had CPU headroom.

|Rate|A1 → B1 read ms/add|Change|A2 → B2 read ms/add (B ran first)|Change|
|---:|---:|---:|---:|---:|
|100|2.091 → 2.374|+13.5%|1.653 → 2.531|+53.2%|
|200|2.685 → 3.191|+18.9%|1.985 → 3.007|+51.5%|

Reject both predictions below. At 200/s Commit means rose by 0.030
and 0.522 ms. HTTP AddItem p99 fell from 31.32 to 18.48 ms in the
first comparison and rose from 15.20 to 18.48 ms in the second.
The two queries' p99s likewise changed direction. Two short pairs
cannot establish a reliable tail benefit.

## Predictions and decision rule before measurement

At eb140bd, [APP_BUDGET](APP_BUDGET.md) attributes 94% of the
256-VU cycle saving in [PAIRED_RESULTS](PAIRED_RESULTS.md) to Lookup
and History. That comparison also changed throughput and available
CPU. Splitting a busy client may reduce queues even at equal arrivals.
Predict at least 5% lower combined read service time per successful
add at high rate in **both** orderings, with both per-call means down.
Reject this prediction if any condition fails. Expect less than 5%
absolute change at low rate in both pairs. Check Commit and HTTP tails
separately. A read win alone does not establish faster cart operations.

Use fresh three-process double SSD clusters in A B B A order. Each arm
warms up then runs low and high in that order. A has two APIs on one
2-CPU gateway, B one 1-CPU gateway per API. Hold total gateway memory
and Go parallelism constant. One SQL subscriber stays on gateway zero.
Follow [ARRIVALS](ARRIVALS.md) with 64 VUs and identical 20 s targets.
Smoke A at 200 then 400/s for 6 s each. Only use passing rates. Stop
escalation on drops, failures, incomplete starts or completions, p99
start lag above 20 ms or resource alarm. Require lag p99 within 5 ms
and create fractions within one percentage point per pair. Require
exact RPC counts, latest-state checks, cross-API retry and the
[AUDIT_SCALE](AUDIT_SCALE.md) partitioned audit beyond load. Compare
counter deltas within process lifetimes only.

### Amendment before the second series

The original A smoke (`raw/gateway-pilot.log`) completed 1,200 and 2,400
adds in six scheduled seconds each with zero drops, p99 start lags
1 and 1.5 ms and 3,987 audited events. In the stopped series (`raw/gateway-stopped.log`)
A passed both windows and B passed 200/s. At 400/s B reached the 64 VU
limit. It completed 7,889 of 8,000 requested cycles in 20.076 s
(393.0/s), with 122 executor drops including slack and p99 start lag
306 ms. All 24,499 executed checks passed. k6 failed its thresholds.
The runner stopped before B replay and audit. The log ends at cleanup
with the Python traceback omitted. Exclude this entire series.

Requalify at 100 then 200/s on B, cap the main comparison at 200/s,
warm at 100/s and repeat all four arms from scratch. Keep the same
decision rules. The reproduction command below runs only the reduced
rates.

## Execution and reproduction

From this directory on a local Docker Desktop Unix socket, with cached
Go modules, local Go and Buf and these existing arm64 images, run the
following commands. Image ID prefixes were urdr-fdb748 b2c50fa27daf
(FDB 7.4.8), postgres:19.0 4ea94de574c1 and grafana/k6:2.4.0
d41bb79cd8de. Use normal Python with assertions enabled.

```sh
set -eu
python3 -B -m unittest gateway_arrivals_test arrivals_test durable_audit_test app_budget_test read_pages_test
build=$(BUF_DISABLE_TELEMETRY=true bash local-build.sh --gateway)
out=${build#Windows build directory: }
test -x "$out/cart"
docker run --pull=never --network none --rm --memory 512m \
  -v "$PWD/$out/check:/check:ro" urdr-fdb748 \
  /check -test.run='^Test(GatewayCompression|ReceiptIdentity|PartitionAudit)$' -test.v
python3 -Bu gateway_arrivals.py smoke "$out" > "$out/smoke.log"
python3 -Bu gateway_arrivals.py ABBA "$out" > "$out/ABBA.log"
python3 -B gateway_arrivals.py report "$out/ABBA.log"
```

The build uses the default combined-lookup protocol overlay with
ServeHTTP measurements only. Neither optimistic Add nor speculative
history reads are built. Each arm gets an internal network, new volumes
and processes, no published ports and no pulls. Containers and volumes
are removed on exit. Remove only the printed build directory after
saving results. Replay these tables offline with
`python3 -B gateway_arrivals.py report raw/gateway-ABBA.log`.

|Component|CPU quota each|Memory limit each (MiB)|
|---|---:|---:|
|3 FDB processes, three coordinators|2|1024|
|PostgreSQL|1|768|
|Single subscriber through gateway 0|2|512|
|2 API processes|2|384|
|A shared gateway|2|768|
|B dedicated gateways|1|384|
|k6|2|512|

17 CPU quota units share 8 vCPUs and 7.75 GiB with unrelated services.
Quotas are ceilings. Go API, subscriber and gateway GOMAXPROCS match
their quotas. Same SQL tables, receipt deduplication and progress update
throughout. The runner requires fsync and synchronous_commit on. Each
command waits for the FDB decision. SQL delivery is asynchronous.
A 512 MiB, 2 CPU audit container runs only after k6 exits.

The main log (`raw/gateway-ABBA.log`) includes an excluded 6 s
100/s warm-up for every arm. Each stage starts a new generator with a
distinct prefix. Each VU owns its cart, creates on first use and after
ten adds, sends command IDs and alternates APIs between iterations.
After each AddItem it checks the latest GetCart line sum then GetTotals
count serially. The k6 executor has 25 ms slack. Extra ticks issue no
requests. Effective rates use completions divided by actual k6 elapsed
seconds including slack. Read cost per add is the sum of LookupDecision
and ReadHistory elapsed nanoseconds divided by successful adds and 1e6.
These are handler times including queueing inside the handler, excluding
transport to it. Pool individual samples across gateways before taking
nearest-rank percentiles. The probe retains times in memory for these
short trials and serializes snapshots outside load.

## Matched windows

The B smoke (`raw/gateway-smoke.log`) delivered 600 and 1,200 adds
with zero drops and p99 start lags of 2 and 2.01 ms. Its gateways
counted 997 and 998 events, matching 1,995 durable events.
In the new series every measured window completed all 2,000 or 4,000
scheduled cycles, with zero drops and zero failed checks. Each Lookup
and Commit count equals adds plus creates. Each History count equals
twice the adds. A1 precedes B1 and B2 precedes A2.

The API split counts successful additions.

|Arm/rate|Adds by API 0/1|Creates|Start lag p95/p99/max ms|Effective adds/s|
|---|---:|---:|---:|---:|
|A1/100| 1001/999 | 256 | 1.00/1.01/20.00 | 99.87 |
|A1/200| 2002/1998 | 448 | 1.00/4.00/35.00 | 199.74 |
|B1/100| 1000/1000 | 256 | 2.00/2.00/8.00 | 99.87 |
|B1/200| 2000/2000 | 448 | 1.00/1.00/9.00 | 199.74 |
|B2/100| 1001/999 | 256 | 2.00/2.00/8.00 | 99.87 |
|B2/200| 2000/2000 | 448 | 1.00/1.00/7.00 | 199.75 |
|A2/100| 1000/1000 | 256 | 1.00/2.00/8.00 | 99.87 |
|A2/200| 2000/2000 | 448 | 2.00/2.00/12.00 | 199.73 |

Gateway time in ms, mean/p95/p99 per call. The last column is a mean.

|Arm/rate|LookupDecision|CommitDecision|ReadHistory|Read ms/add|
|---|---:|---:|---:|---:|
|A1/100| 0.869/1.935/8.131 | 2.811/5.867/19.142 | 0.555/1.371/3.480 | 2.091|
|A1/200| 1.035/3.245/10.956 | 3.229/8.863/23.416 | 0.767/2.373/6.818 | 2.685|
|B1/100| 0.903/2.025/3.899 | 2.621/5.738/9.882 | 0.678/1.435/2.879 | 2.374|
|B1/200| 1.204/2.911/5.206 | 3.259/7.892/13.018 | 0.926/2.241/4.284 | 3.191|
|B2/100| 0.977/1.997/6.500 | 2.868/5.780/13.571 | 0.715/1.462/3.361 | 2.531|
|B2/200| 1.145/2.903/6.331 | 3.002/7.533/13.128 | 0.867/2.037/4.656 | 3.007|
|A2/100| 0.624/1.553/2.822 | 2.405/5.926/11.180 | 0.475/1.117/2.093 | 1.653|
|A2/200| 0.734/2.031/4.191 | 2.480/5.595/10.727 | 0.585/1.477/3.184 | 1.985|

k6 HTTP duration in ms, mean/p95/p99 per request.

|Arm/rate|CreateCart|AddItem|GetCart|GetTotals|
|---|---:|---:|---:|---:|
|A1/100| 7.56/33.32/86.93 | 3.98/8.25/24.87 | 0.94/2.31/5.88 | 0.72/1.84/4.43 |
|A1/200| 7.26/29.24/58.96 | 4.74/13.36/31.32 | 1.30/3.72/11.03 | 1.01/2.87/7.97 |
|B1/100| 4.91/12.01/18.41 | 3.94/8.73/14.08 | 1.07/2.37/4.12 | 0.76/1.64/3.19 |
|B1/200| 6.16/15.17/20.27 | 5.03/11.64/18.48 | 1.48/3.55/6.28 | 1.06/2.54/4.69 |
|B2/100| 5.61/12.85/43.57 | 4.24/8.21/21.72 | 1.14/2.34/5.82 | 0.80/1.77/3.42 |
|B2/200| 6.22/18.75/27.31 | 4.60/10.64/18.48 | 1.37/3.19/6.68 | 0.99/2.39/5.24 |
|A2/100| 4.31/10.73/18.02 | 3.42/8.17/13.78 | 0.79/1.90/3.42 | 0.61/1.44/2.57 |
|A2/200| 4.69/15.04/25.06 | 3.66/8.18/15.20 | 0.96/2.36/4.80 | 0.76/1.94/3.62 |

## Resource measurements

Effective cores are cgroup CPU seconds divided by wall seconds around
k6, including short Docker sampling overhead. The generator samples
itself from inside its container. Each other column includes all
processes in that service container. The subscriber uses G0 only.

Average cores used during each window.

|Arm/rate|API0|API1|G0|G1|Sub|FDB1|FDB2|FDB3|SQL|k6|
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
|A1/100| 0.044| 0.044| 0.168| –| 0.022| 0.114| 0.077| 0.092| 0.017| 0.092|
|A1/200| 0.085| 0.083| 0.299| –| 0.035| 0.191| 0.137| 0.163| 0.028| 0.164|
|B1/100| 0.041| 0.041| 0.105| 0.069| 0.021| 0.090| 0.094| 0.087| 0.017| 0.083|
|B1/200| 0.092| 0.092| 0.216| 0.158| 0.039| 0.170| 0.193| 0.175| 0.032| 0.169|
|B2/100| 0.041| 0.042| 0.106| 0.071| 0.021| 0.092| 0.100| 0.091| 0.017| 0.086|
|B2/200| 0.087| 0.086| 0.205| 0.148| 0.039| 0.164| 0.185| 0.168| 0.031| 0.161|
|A2/100| 0.040| 0.040| 0.155| –| 0.021| 0.111| 0.097| 0.065| 0.017| 0.083|
|A2/200| 0.082| 0.083| 0.287| –| 0.035| 0.190| 0.179| 0.114| 0.029| 0.156|

VM pressure is CPU some, IO full and memory full stall time as a
percentage of the window. Available is minimum sampled MemAvailable
at roughly two-second intervals. Peaks are cgroup memory.peak through
the end of that window in the same order as above, skipping G1 in A.
The logs retain usage, throttled period percentage, throttled
microseconds, end memory and peak memory for each role. k6 end memory
is unavailable (zero placeholder). The guard stops at less than
512 MiB available, memory full avg10 at least 10% or host disk free
below 12 GiB.

|Arm/rate|CPU/IO/RAM %|Available MiB|Peak MiB by role|Throttled|
|---|---:|---:|---:|---:|
|A1/100| 4.42/1.52/0.73 | 2939 | 25/42/45/32/67/55/65/82/50 | none |
|A1/200| 7.39/2.63/0.79 | 2920 | 25/42/58/32/82/55/80/87/53 | none |
|B1/100| 3.52/1.34/0.33 | 2926 | 24/39/34/35/34/60/65/62/82/50 | none |
|B1/200| 7.01/2.57/0.36 | 2883 | 25/40/39/36/34/60/79/72/85/52 | none |
|B2/100| 3.71/1.39/0.40 | 2916 | 24/41/41/33/32/57/66/63/82/50 | none |
|B2/200| 6.50/2.45/0.44 | 2862 | 25/41/45/36/32/59/78/72/85/53 | none |
|A2/100| 3.35/1.76/0.40 | 2931 | 25/43/44/32/69/63/56/82/51 | none |
|A2/200| 5.83/2.23/0.35 | 2917 | 25/45/56/32/78/77/56/84/52 | none |

## Replay and durable state

All four main arms passed. Each arm had 6,600 successful adds and
768 creates including warm-up. Then API 0 created a separate cart
and added one unit. API 1 added a second unit before retrying the
first AddItem with its original ID. The retry returned the original
response including the token. Both APIs read two units in the cart
and totals. These three new events are outside timing.

|Arm|Gateway events before replay|After replay|Durable events|Audit partitions|
|---|---:|---:|---:|---:|
|A1|7368|7371|7371|64|
|B1|3684 + 3684|3686 + 3685|7371|64|
|B2|3685 + 3683|3687 + 3684|7371|64|
|A2|7368|7371|7371|64|

Each row starts with fresh processes and a fresh database. No gateway
restarted within a row. The audit waits for the cursor to drain, scans
the feed, history, heads and outcomes independently of gateway counters,
compares partitioned records with SQL receipts, totals and progress and
rechecks the boundary. Each row yielded 769 streams, 6,602 units and
zero rejections. Agreement after drain establishes eventual agreement
in these trials. It does not test crash recovery or atomicity across
FDB and SQL. The four measured pairs had 24,000 adds and 48,000
latest-state queries across all windows, excluding warm-up and replay.

## Limits

API add counts differed by at most four per window. At 200/s the
shared gateway used 0.287–0.299 cores and the split gateways together
used 0.353–0.374. G0 also served the subscriber. No measured container
reported CPU throttling. Host free space stayed at 25 GiB or more
at checks. VM CPU, memory and IO stalls were nonzero and A1 showed
both higher memory pressure and longer tails than A2. This does
not identify a cause. The split changes FDB client count, connection
pools and parallelism per process together. A hot API cannot borrow
the other gateway's quota. Both gateways share the same FDB storage,
subscriber, SQL, virtual disk and scheduler. FDB warned that memory per
process was below its recommendation. These rates measure latency at
fixed work. They establish neither saturation throughput nor failure
isolation, and cannot predict the effect of adding cloud hosts.

Validation was limited to the offline experiment tests and real
database runs above. The full repository check can install npm
dependencies and start services on ordinary Compose networks, outside
the local-only constraints.
