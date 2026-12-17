# Local stage receipts for the seven-host ascent

This is offline verification. No new Spot run or seven-host performance
result exists. The [lost run](../seven/README.md) produced no original
DB before its cluster became unreachable.

## Protocol

Keep one SkyPilot job on seven hosts. Preserve FDB on 0–2, two Gateways
on 3–4, the application and SQL on 5, and k6 and otelop on 6. FDB,
PostgreSQL, process samplers and the Go audit driver stay up. Seed 65,536
carts once. Use the same ascending 512/640/768/896/1024/1280 requests/s,
10 s warm-up, 40 s measurement, settlement and final all-ID audit.

1. After DRAIN, the Go driver records a run-specific marker and waits.
   Rank 5 stops the subscriber, writer and proxy with the existing mise
   service wrappers. Rank 6 waits for k6 to exit successfully. Both
   stop their Collectors. A detached seven-rank command waits for both.
2. A second command tells the other ranks to stop the Gateways and
   remaining Collectors and waits for all seven flush markers. A service
   must exit cleanly before its wrapper writes the marker. Each restart
   removes old service markers. No live DB file is copied.
3. The existing foreground `sky exec` transfers checksummed evidence
   from all ranks. On rank 6 it also requests a clean otelop shutdown.
   Require the fresh flush marker, a nonempty DB and no WAL. Encrypt
   the original bytes with a fresh AES-GCM key via `--secret`, binding
   the phase, absolute run cutoff and rate to every frame. Sequence
   numbers and an authenticated final empty frame reject gaps and cuts.
4. On the controller, validate the generation on all seven ranks,
   stage sequence, offered counts, monitor files and the authenticated
   original inside a private temporary directory. Open DuckDB read-only
   with external access disabled. Check the current window for writer
   spans, k6, both Gateway instances and CPU metrics from all seven ranks.
   Sum the peaks of the cumulative k6 request and unsent series per rate
   across warm-up and measurement and compare with driver receipts.
   These checks detect missing signals but cannot prove that every
   sampled span or every host sample arrived.
5. Record the cluster name, stage, size, telemetry counts and SHA-256
   hashes and rename the directory in place. Only now acknowledge the
   stage through a detached command. Reopen the same cumulative DB,
   restart Collectors and services, check Gateway readiness and listener
   ownership, then wait for all seven ready markers. The next watcher
   releases the driver. After the last receipt it releases the final
   placement and SQL/ACK audit instead. The normal final capture remains.

## Restore without any cluster

From `experiments/foundationdbcart`, set `run` to the existing private
`.local/urdr-width-<epoch>` directory. Preserve its stop, group.json,
results.json if present, and complete stage folders. No cloud command
or decryption key is needed to read a published generation. The key
is transient. The recovered file contains the original plaintext and
must stay private. A restored run may live in a different parent folder.

```sh
test -f "$run/stop" || exit 1
stage=$(python3 -B - "$run" <<'PY'
import sys
from pathlib import Path
import capacity_cli as cli
root = Path(sys.argv[1])
received, damaged = cli.receipts(root)
print("damaged", damaged, file=sys.stderr)
if not received:
    raise SystemExit("no intact receipts")
print(root / f"stage-{received[-1]}")
PY
) || exit 1
cat "$stage/receipt.json"
python3 -B capacity_report.py "$stage" --intervals
duckdb -readonly -no-agent -init /dev/null "$stage/otelop-0/otelop.duckdb" -c '
SET enable_external_access=false;
SELECT count(*) AS spans FROM spans;
SELECT service_name, count(*) AS series FROM metric_series GROUP BY ALL;'
```

Each stage folder holds a cumulative driver log, placement evidence,
seven sampler files and the DB through that rate. Do not add overlapping
generations together. Ignore temporary directories. The receipt records
the audit as unconfirmed at capture time. Only the final run-level
`results.json` can report a verified or failed SQL/ACK audit. If the
controller itself was lost before writing it, keep that verdict unknown.
`verified` refers to removal only.

The first transfer can fail before any recoverable DB exists. A failure
during a later transfer can lose that stage and subsequent work. Once
published, a receipt survives subsequent control failures even if the
head, receiver or any other VM disappears. The retained prefix is useful
for diagnosis. A reported node loss disqualifies the seven-host run.
No reconstruction from logs, external bucket, secondary cluster,
replacement, direct SSH or provider API is involved.

## Time and comparison limits

The 22-minute work budget includes stage transfers and readiness.
Final capture retains three minutes and cleanup five. Each stage adds
three detached control jobs and one foreground transfer to the original
end-of-run flow. A transfer is capped at 110 s and a local query at 20 s,
both limited by the remaining work budget. A dead controller or stalled
export cannot authorize the next stage. The original alarm, watchdog,
cost warnings, bounded recovery and scoped removal still apply.

The receiver-only local stop and restart took 0.426 and 0.460 s on
Linux arm64 with a simulated acknowledgment. A 17,838,080-byte fixture
used 24,100,609 bytes of encrypted text frames. Local container replay
took 1.066 s including startup. These omit SkyPilot queue latency, real
network transfer and restarting application processes. Each transfer
includes the entire cumulative DB. There is no measured seven-host
overhead or assurance that all stages fit. Restarts reset service
counters and connections. Use each window separately. The intervals
can also change cache warmth and allow background data movement.
The prior placement and audit rejection criteria remain in force.

## Offline checks on 15 December 2026

See checks (`offline.txt`) and 15 staged files (`bundle.sha256`).
Run the shared-lock tests and offline cached build in
[the CLI procedure](../../CAPACITY_CLI.md). The build also runs the
receipt, plan, owner, k6 receipt, timing and mock audit Go tests.
The 72 isolated Python tests include a fake executable with one launch,
six local receipts, final capture and removal. Failure injections cover
first transfer failure, replay, stale generation, missing monitor,
interruption, tag or frame loss, WAL, absent k6 totals or host data,
failed listener restart, local corruption and audit interruption.

The same confirmed INIT and unreachable recovery path was injected
after 512, 640 and 768 respectively. The last published rate survived
each time. The CLI cannot identify which rank disappeared from this
status. These are equivalent controller failures, not live VM failures.
The fake CLI uses synthetic DB and query responses. Separately, the
real closed [three-host fixture](../ascent/README.md) passed a
stage-bound AES-GCM round trip, byte comparison and the complete
read-only historical SQL check. All six k6 totals matched. This fixture
has three hosts and no Gateway with the new IDs, so it cannot pass as
a seven-host measurement.

A separate isolated Linux arm64 smoke used the cached mise, Pitchfork,
Collector and otelop 3.1.0 on a disposable copy of the fixture. The real
rank-6 pause code closed the receiver twice with no WAL. Both copies
retained all 33,521 historical spans. Local Collector points for fdb-6
grew from 612 to 1,224. These synthetic lifecycle checks are separate
from the unchanged historical original. Private scripts and outputs
are retained in `.local/direct/` (replay.sh, verify.sh, check,
latest/receiver.sh, received.duckdb and latest/*.duckdb). They depend
on the local cached images, tools, historical DB and shared lock. Git
holds the tests, source, checks and manifests only. The real seven-rank
barriers, service restarts under load, Spot loss and live timing remain
untested.
