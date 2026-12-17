# Locating work inside the joined processes

Sample CPU in both joined App and Gateway children under the
[shared cart workload](HYBRID_CODEC.md). Use HYBRID_PROFILE=1,
HYBRID_DURATION=medium and HYBRID_MODEL=binary, with independent
SQL writes. Collect only in the comparison children. Inspect
combined flat and cumulative Go profiles after exit. The profiles
include startup and initial writes. Do not compare throughput from
this instrumented run with an uninstrumented run.

After correctness checks, group successful append positions by
their ten transaction bytes, keeping batch order distinct. Read
the preceding position for each cart from the same response array.
COHORT records packet count, total appends, appends in packets
with one shared preceding database version, then appends at each
packet's latest preceding database version. Include singletons.

A consistent preceding version could help a future cache reuse
several previously committed heads at one read version. Low overlap
would leave a read on most packets. Neither metric establishes that
a cached value is current. Decisions with no event also update the
head. This diagnostic does not change how FDB reads or validates
any command.

## First sample

Both children exited cleanly and all checks passed (`raw/hybrid-model-medium-binary-profile.txt`).
Use the PROFILE directory printed by hybrid.sh as the input to
`go tool pprof -top -nodecount=23 "$dir"/*.pprof` and
`go tool pprof -top -cum -nodecount=50 "$dir"/*.pprof`.
The two children contributed 24.06 CPU seconds combined. The
flat view (`raw/hybrid-profile-flat.txt`) attributes 35.54% to
runtime.cgocall. The cumulative view (`raw/hybrid-profile-cumulative.txt`)
places 29.59% in fdb_run_network, 53.91% in HTTP connection serving
and 23.82% in the AddItem handler. These include nested calls and
cannot be added. The FDB network thread handles both reads and
writes. This sample does not isolate head reads or elapsed I/O wait.

Of 262,144 appends in 36,297 transactions, 186,623 (71.2%) belonged
to packets with a shared prior database version. 216,823 (82.7%)
had the newest prior version within their packet. Test the uniform
case first. Require a regular conflict range for every cached head
and a fresh read on retry. Keep this optional and compare without
profiling.
