# FoundationDB cart tuning on Docker Desktop

On the shared local VM, mean successful adds per second increased
from 789.9 to 1,000.7 (+26.7%) at 128 VUs and from 903.6 to 1,102.7
(+22.0%) at 256. Both repeats at both levels had lower p95 and p99.
At 32 VUs the direction of throughput changed with run order and
p99 was worse in both comparisons. Low-load parity is unresolved.
These are observations for two changes together in a closed loop.
The independent EC2 hosts, their CPU contention, remote disk latency,
network effects and the cause of the Spot tail remain unverified.
Neither run establishes an FDB saturation point.

## Starting evidence

The [Spot series](SPOT_RESULTS.md) did not establish an FDB ceiling.
Reaggregating the archived 74,755 spans by the original stage timestamps
gives the following sums of sampled RPC durations in seconds for the four
node double configuration. These are overlapping server times at 0.5%
sampling, not elapsed wall time or CPU.

| VUs | LookupDecision | ReadHistory | CommitDecision |
|---:|---:|---:|---:|
|128|4.6 / 5.0|14.5 / 15.4|12.1 / 10.5|
|256|8.4 / 8.2|25.8 / 25.7|19.6 / 22.7|

The two API/gateway hosts averaged 72.0–77.5% non-idle CPU per stage
across these four stages. The archive does not split CPU by process.
LookupDecision p95 was 8.82 / 10.16 ms and 17.84 / 17.20 ms respectively.
ReadHistory is frequent because a command checks its stream and each
query checks the head again. The App already caches immutable events.
A command with an ID checks for replay before folding and submits a
version-checked decision afterwards. CommitDecision already starts the
outcome and head reads together. Removing the lookup unconditionally
would let application code run again before recovering a recorded result.

## Local method

Use the prerequisites and artifacts in [README](README.md), a running
local otelop with OTLP HTTP on 4318 and the grafana/k6:2.4.0 arm64 image.
Run from this directory in a disposable checkout of the tuned revision.
Keep the same shared LOAD_LOCK throughout and avoid other load tests.
The profile build exposes diagnostics in the isolated Docker network
and on ephemeral loopback ports. Use only on a trusted development host.

Each series starts with empty persistent volumes, four FDB 7.4.8 processes
(double SSD, three coordinators), two API/gateway pairs, one subscriber
using gateway 0, and PostgreSQL 19.0 with fsync and synchronous_commit on.
Each API knows one logical gateway URL. Only the subscriber performs SQL work.
The 8 CPU, 7.75 GiB Docker VM is shared with unrelated containers.
Limits per container are 2 CPUs/1 GiB per FDB process (128 MiB cache),
1 CPU/384 MiB per Go process with GOMAXPROCS=1, 1 CPU/512 MiB for SQL
and 2 CPUs for the k6 generator. Limits overcommit the VM.

Unmodified tests/load/cart.js alternates the two replicas per iteration,
with command IDs, ten adds per cart and both queries checked after every
add. Warm up for 15 s at 32 VUs, then run 32, 128, 256, 128, 256 for
60 s each with an audit after each stage. Repeats share growing state.
Count successful adds including graceful completions divided by scheduled
seconds. Check against the change in SQL add receipts. Latencies are k6
HTTP durations in ms. Gateway sampling is 0.1% throughout. OTel windows
cover the docker run invocation including startup and graceful completion.

## Sustained load

Pairs are cf21140 / tuned in chronological stage order.

|VUs|Successful adds|AddItem/s|Add p95|Add p99|
|---:|---:|---:|---:|---:|
|32|60342 / 47589|1005.7 / 793.1|49.27 / 55.92|87.14 / 105.55|
|128|48838 / 59214|814.0 / 986.9|216.54 / 156.33|289.30 / 240.92|
|256|49303 / 64742|821.7 / 1079.0|399.59 / 264.56|550.44 / 381.81|
|128|45950 / 60869|765.8 / 1014.5|219.98 / 151.74|333.09 / 253.80|
|256|59130 / 67580|985.5 / 1126.3|339.37 / 280.07|509.97 / 401.72|

Gateway OTel p95 in ms with sample counts in parentheses. The small samples make tail estimates noisy.

|VUs|LookupDecision|ReadHistory|CommitDecision|
|---:|---:|---:|---:|
|32|6.65 (64) / 11.0 (45)|11.24 (199) / 13.55 (144)|16.62 (57) / 24.99 (49)|
|128|23.61 (41) / 28.77 (67)|41.37 (142) / 33.74 (205)|75.29 (63) / 74.88 (56)|
|256|57.66 (57) / 34.11 (80)|101.16 (171) / 51.48 (185)|162.82 (64) / 102.8 (75)|
|128|36.52 (52) / 26.49 (61)|58.72 (149) / 33.3 (182)|96.19 (48) / 65.66 (67)|
|256|70.51 (55) / 51.59 (65)|78.71 (179) / 47.01 (205)|130.1 (79) / 92.57 (70)|

Mean sampled CPU % per container and maximum sampled memory in MiB for each role. 100% is one CPU. Docker stats samples are about five seconds apart. Lag is cumulative receipt p95 / p99 in ms from event construction to SQL insert, excluding final SQL commit and Ack.

|Build|VUs|API|Gateway|FDB|Subscriber|SQL|Lag|
|---|---:|---:|---:|---:|---:|---:|---:|
|Base|32|27.8%, 39|50.7%, 59|29.3%, 190|2.8%, 12|4.9%, 88|39.3 / 73.5|
|Base|128|36.2%, 62|54.8%, 76|27.6%, 224|2.0%, 13|5.1%, 83|132.4 / 216.8|
|Base|256|41.8%, 90|58.5%, 91|25.7%, 224|1.8%, 13|6.9%, 103|189.2 / 325.9|
|Base|128|35.0%, 94|51.7%, 87|26.2%, 250|1.8%, 13|7.6%, 114|184.5 / 314.8|
|Base|256|42.4%, 119|57.4%, 94|27.0%, 287|1.6%, 29|4.7%, 135|198.4 / 331.7|
|Tuned|32|31.3%, 38|52.5%, 52|29.3%, 189|3.1%, 34|5.2%, 57|53.5 / 101.7|
|Tuned|128|41.4%, 63|59.5%, 73|31.2%, 223|2.3%, 12|7.0%, 83|114.1 / 196.9|
|Tuned|256|47.8%, 97|63.3%, 87|32.0%, 232|2.2%, 13|6.9%, 98|154.7 / 246.1|
|Tuned|128|43.3%, 101|62.5%, 80|33.9%, 276|2.6%, 11|7.1%, 122|147.9 / 241.0|
|Tuned|256|45.9%, 132|62.0%, 94|31.5%, 294|2.2%, 22|10.7%, 142|160.6 / 256.2|

Every stage passed all four k6 checks with zero failures. Including
warm-up, the two series settled at 314,366 / 342,356 events and
285,413 / 310,835 adds. Gateway event sums, SQL progress and receipt
counts agreed after every stage. Add counts matched units and no SKU
totals disagreed with receipts. No FDB callback retries or expected
version conflicts were recorded under this workload. Settled backlog
was zero. The sampler subtracts a later SQL count from earlier gateway
counts, so negative samples are possible and live peaks are unreliable.

## Low-load control

The initial 32 VU stage lost 21.1% throughput. Repeating from empty
volumes with the same 15 s warm-up and a single 60 s stage in reverse
build order gave 41,657 / 48,576 adds (694.3 / 809.6 per second,
+16.6%), p95 54.12 / 49.90 and p99 76.29 / 79.03. Across the two
starts the means were 850.0 / 801.4 per second (−5.7%). Baseline
variation exceeds the difference in means. The p99 penalties were
18.41 ms and 2.74 ms. Both runs drained with zero check failures,
zero mismatches and 61,308 / 66,632 receipts including warm-up.

For that repeat, gateway p95 was 8.46 / 5.38 ms for lookup, 12.45 /
7.97 for history and 35.14 / 25.84 for commit. Cumulative delivery
p95 was 45.77 / 44.21 and p99 70.11 / 78.26. Mean CPU % and maximum
MiB in baseline then tuned order were API 34.8%, 35 / 32.9%, 36,
gateway 62.7%, 55 / 57.0%, 47, FDB 32.0%, 171 / 32.6%, 180,
subscriber 3.6%, 34 / 3.5%, 36 and SQL 8.7%, 57 / 7.0%, 64.

I also rolled back each change separately in disposable builds.
For each, use the three non-test Go sources from the tuned trial,
substitute the indicated file from cf21140, build with the same
build.sh Go build command and run tune.py with 32:15 32:60.

|Retained change|File reverted|Adds|Add/s|p95|p99|Lookup / history / commit p95|Lag p95 / p99|
|---|---|---:|---:|---:|---:|---:|---:|
|ReadTransact|main.go|46425|773.8|50.76|77.08|7.80 / 9.80 / 20.18|47.93 / 79.79|
|Compression threshold|service.go|43907|731.8|52.89|87.41|8.83 / 15.03 / 18.00|44.91 / 75.98|

Both passed and drained. Neither rollback improved both throughput
and p99 over the tuned repeat. These single controls do not isolate
a causal low-load penalty. Keep both changes in this trial for the
repeated 128 and 256 VU gains. Before extrapolating to production,
repeat with isolated CPUs and interleaved fresh starts on independent
hosts, especially at 32 VUs.

## Profiles and decisions

Separate fresh 24 s trials at 128 VUs used an instrumented source copy.
CPU and counter deltas cover about 15 s from second four, independently
per process. Allocation and block pprof snapshots are cumulative from
process start to the end of the CPU sample. Overlapping goroutine waits
add up. Go sampling cannot resolve native FDB thread CPU.

| Per completed API add in the profile | CPU ms before / after | Go allocated kB before / after | allocations before / after |
|---|---:|---:|---:|
|Both APIs|0.78 / 0.71|60.2 / 59.3|843 / 815|
|Both gateways|1.18 / 1.04|32.8 / 32.9|502 / 506|
|Subscriber|0.021 / 0.020|3.59 / 3.54|32 / 32|

There were 15,511 / 17,407 completed AddItem calls in the profile windows.
These ratios include creates, queries and projection work in flight at the
boundaries. In baseline allocation profiles, HTTP Transport.roundTrip
accounted for 15% of API allocation space, ReadHistory for 11% of gateway
space and pgxpool.Exec for 23% of subscriber space. Allocation savings on
the gateway were negligible. In baseline API block profiles the client
stack accumulated 1,082 s in ReadHistory, 670 s in CommitDecision and
336 s in LookupDecision. In gateway profiles FDB future waits accounted
for 93% of sampled blocked time. runtime.cgocall accounted for 47% of
flat CPU samples and gzip writer Close for 5% cumulatively.

| Gateway operation | Calls before / after | Mean ms before / after | Mean request bytes before / after | Mean response bytes before / after |
|---|---:|---:|---:|---:|
|LookupDecision|17065 / 19095|11.48 / 8.51|138 / 138|20 / 0|
|ReadHistory|48090 / 53823|14.44 / 11.32|36 / 36|118 / 105|
|CommitDecision|17060 / 19146|27.68 / 26.21|171 / 172|66 / 41|
|Pull|298 / 339|16.19 / 13.76|11 / 11|2425 / 2430|
|Ack|298 / 337|24.08 / 22.02|33 / 33|20 / 0|

Bytes are HTTP bodies from Content-Length and Write, after compression
where applicable. They exclude headers, FDB traffic and replication.
The HTTP duration is inside the gateway handler. Mean API AddItem handler
time was 69.50 / 60.79 ms, GetCart 21.28 / 17.41 and GetTotals 15.45 / 12.05.
The SQL statement took 5.11 / 4.74 ms per batch. RPC counts per add stayed
near 1.1 lookup, 3.1 history and 1.1 commit, including the creates.

* Use ReadTransact for lookup, history, pull and watermark checks.
  Database.Transact previously called Commit and waited on a native
  future even after a read-only callback. This is a client-side cost,
  not evidence of an additional durable network commit. Lookup Get took
  9.14 / 8.45 ms versus 11.44 / 8.46 ms for the full service method.
  History head Get took 9.02 / 8.26 ms. Only 31,044 / 34,735 history
  ranges were needed, returning 32,595 / 36,507 rows and averaging
  4.89 / 4.64 ms per range. Most folds were already incremental.
  CommitDecision and Ack still use Transact. Concurrent outcome/head
  reads took 9.27 / 8.66 ms through version decode. Time from the last
  mutation through the versionstamp was 18.24 / 17.42 ms.
* Match the App's 1 KiB gzip threshold. Previously every sampled gateway
  response was compressed, including empty messages. After the change
  no command or history response in this profile was compressed, while
  328 of 339 Pull responses still were.
* Rejected skipping the pre-decision check or trusting cached heads.
  Both can change behavior with a second writer or ambiguous response.
  Kept the existing data layout, pinned replay and single SQL consumer.
  No migration, changed durability setting or new routing dependency.
  A hot cart still serializes on its head. Adding a replica does not
  split that key or the subscriber watermark. Both pairs share one FDB
  failure domain and SQL outages can still hold up token waits.

## Reproduction

Use a fresh copy of each revision. The following creates the baseline
from Git without editing another working tree. For a new checkout run
`go mod download` at the repository root first.

```sh
set -eu
: "${LOAD_LOCK:?set a common absolute lock path}"
here=$PWD
mkdir -p .local
ref=$(mktemp -d)
git -C ../.. archive cf21140 | tar -x -C "$ref"
old=$ref/experiments/foundationdbcart
cp tune.py probe.py "$old/"
cp -R _probe "$old/"
(
  cd "$old"
  python3 lock.py bash build.sh
  cp .local/cart "$here/.local/base"
)
python3 lock.py python3 tune.py base >.local/base.log
(cd "$old" && python3 lock.py python3 probe.py base-pp)
cp -R "$old/.local/base-pp" .local/
python3 lock.py bash build.sh
python3 lock.py python3 probe.py light-pp
python3 lock.py python3 tune.py cart >.local/light.log
for label in base light; do
  python3 tune_summary.py ".local/$label.log"
  python3 profile_summary.py ".local/$label-pp"
  for kind in cpu block allocs; do
    for role in api storage subscriber; do
      go tool pprof -top -cum .local/"$label"-pp/"$role"*."$kind"
    done
  done
done
python3 lock.py python3 run.py 3 test
python3 lock.py python3 await.py
python3 lock.py python3 fault.py
(cd ../.. && python3 experiments/foundationdbcart/lock.py mise run check)
for binary in cart base; do
  python3 lock.py python3 tune.py "$binary" 32:15 32:60 >".local/repeat-$binary.log"
done
```

The profile summary prints role, allocated bytes and allocation count,
then operation, calls, mean ms, input bytes, output bytes and gzip count.
For internal ranges the output column counts rows. For head and lookup
it counts FDB value bytes. The load summary prints each role's sample
count, mean CPU and maximum memory, then span count and p95 by RPC.
Query promptly while the local receiver retains the windows.

## Correctness

The repository-wide `mise run check` passed. Before tuning, the new HTTP test saw gzip on the 32-byte event and the
read-only probe observed four commit paths. Both passed after tuning.
On a fresh three-process double cluster, the real contract suite passed,
including the competing decisions, discarded initial response, replay,
changed payload rejection, delivery identity and watermark test.
The token wait test passed 12,131 checks with 6,360 receipts and 5,771
units. In fault.py, 237 writes succeeded with one FDB process down,
the first 5.14 s after the kill. After restoration the test killed both
App and gateway and cleared the FDB acknowledgement while retaining SQL.
All 628 acknowledged add outcomes replayed identically, changed payload
reuse failed and redelivery left 629 receipts including create, progress
629 and 628 units. A successful wait covers the SQL transaction before
acknowledgement. It cannot prevent redelivery or protect against later
independent SQL data loss.
