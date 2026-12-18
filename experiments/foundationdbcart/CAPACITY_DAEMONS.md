# FDB job lifecycle and local verification

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


## Historical offline checks

The offline suite passed 58 tests including partial starts, dependency
ordering, stale evidence, asymmetric placement rejection, interrupted
generation, loss of the flush marker and the fake CLI teardown.
The signal handler is shared with standard revision 694ced7. Its earlier
InterruptedError could be caught by an OSError retry during receiver
connection or a timed child wait. A regression test reproduced the retry.
After the change a RuntimeError escapes both paths, the interrupted audit
child is reaped and the macOS checks below pass again.
The cached Linux amd64 build passed nine targeted Go tests. The bundle
contains 15 files. The two compressed Go binaries were also decompressed
and matched to that build. No SkyPilot command, cloud job, sustained
load, full repository check or push was run. The full check has additional
tool, database and network requirements outside this experiment.

### Real process checks

The saved observations (`raw/capacity-otel/daemons.json`) separate two
fixtures. Both used the shared lock. The Linux fixture ran with Docker
networking disabled and only loopback. It used the pinned arm64 tools,
a disposable PostgreSQL 19 installation, three private mise homes with
three distinct loopback addresses, the staged daemon definitions and
the actual FDB 7.4.8 processes. The init and seed sequence was reduced to
an empty schema and one AddItem through the application. The fixture used
a one-iteration k6 wrapper with a short idle period, 100% trace sampling
and TestCapacitySmokeAudit. It verified one receipt, two units, one
committed and acknowledged operation and zero backlog.

The PostgreSQL shell subcommand was subsequently renamed to avoid
colliding with the old local fixture. The VM guard stopped the fixture during shutdown at 7.46% full memory PSI
against a 5% ceiling. The subscriber flush marker existed. The DB had a
WAL and no done marker. It was excluded. The second generation and complete
Linux shutdown remain unverified. The heavy fixture was not repeated.
All 14, 12 and 15 local sampler lines for ranks 0, 1 and 2 respectively
were recovered from the job stream. The saved role rows are offsets in
seconds relative to the request clock, CPU ticks at 100 Hz and RSS bytes.

| Rank | Role | Samples | Tick delta | Peak RSS MiB |
|---|---|---:|---:|---:|
| 0 | transaction / Storage | 13 / 13 | 9 / 20 | 74.9 / 76.6 |
| 1 | transaction / Storage | 11 / 11 | 16 / 10 | 77.2 / 77.4 |
| 1 | writer / Gateway / proxy | 7 / 8 / 7 | 0 / 30 / 5 | 38.4 / 54.4 / 40.3 |
| 1 | subscriber / SQL | 4 / 12 | 4 / 0 | 38.9 / 109.5 |
| 2 | transaction / Storage | 14 / 14 | 12 / 5 | 80.0 / 76.6 |
| 2 | k6 / otelop | 2 / 15 | 0 / 47 | 38.3 / 137.5 |

These three logical ranks shared a kernel and PID namespace. Unlabelled
processes and Collector totals cannot be attributed independently. Two
k6 samples are insufficient for headroom estimates. No high-rate interval
was attempted.

The lightweight macOS check used loopback-only outbound access, the
same mise and pitchfork versions, a private home, a 256 MB otelop limit
and unused local ports. It started the actual rank-2 dependency graph
with the native Collector and otelop. TestCapacityTelemetry emitted the
two propagation spans. A single k6 iteration emitted a counter and slept.
The interruption case signalled the controller during that sleep. The
Collector then receiver flushed, both private supervisors exited, and the
normal CLI snapshot routine using a fake transport restored byte-identical
3,682,304-byte databases. The hashes and read-only results are saved.
The normal and interrupted files respectively had two spans each, 360
and 269 host points, 11 and 5 k6 points, and one service duration each.
Iteration completion metrics were absent after SIGTERM. These files are
probe results. The separate pre-migration real-App captures in the k6
procedure remain the evidence for end-to-end traces.

Check the next authorized real run against the fixed placement and time
budget in the k6 procedure. Confirm the private supervisor stops on each
host, the new generation acquires its own ports and all three ranks drain
before declaring the snapshot recovered. No capacity or scaling result
can be inferred from these checks.
