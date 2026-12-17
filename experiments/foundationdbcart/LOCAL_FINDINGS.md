# FoundationDB cart evidence index

**Keep the trial's combined lookup, serial history reads and synchronous
writes.** The strongest reason to change practice is correctness under
ambiguous replies. Retry the same command ID and payload, then reconcile
durable identities through the subscriber. A gateway event counter can
miss a committed write. PostgreSQL remains urdr's built-in store.

This checkout combines cee5b68 with only the additions from
a5f5eae..615d6bf and f729ad9..fe4a248. The revisions below identify
historical experiments. No performance series was rerun or pooled here.

## Decisions and counterexamples

| Evidence and reproduction | What the comparison supports |
|---|---|
| [Original local run](RESULTS.md) on a235b9c, [initial host study](SPOT_RESULTS.md), [tuning](TUNING.md), [combined lookup](SCALING.md) | The closed-loop cart includes creation, writes and two latest reads. Fewer RPCs helped under load. Low-load tails and a busy gateway rule out treating this as a storage ceiling. |
| [Paired runs](PAIRED_RESULTS.md), cf21140 vs f7bcf80, four FDB hosts and two gateways | Successful adds rose 14.7% at 128 VUs and 5.6% at 256. Compression and read-only transaction changes traveled with lookup. No isolated lookup effect follows. |
| [Offline audit](OFFLINE_AUDIT.md), f729ad9 records, fe4a248 analysis | Tuned r1 at 256 VUs reproduces r = .95832 across 18 windows. Dropping two ramp windows per visit gives .53293. Log hosts also ran storage. The interrupted series had 27 excess receipts and 28 retries, disproving one extra receipt per retry. |
| [Direct calls](LOCAL_COMMIT.md), [future split](FUTURE.md), [server timing](SERVER_TIMING.md) on a5f5eae with 615d6bf probes | On three local double-SSD processes, waiting for readiness dominated the future. Log push accounted for 38–52% of pending time. Reject universal majority and reliable 95% rate retention at 128 or 192 versus 256 direct clients. Concurrent sync was rare and associated with longer waits. |
| [Cycle budget](APP_BUDGET.md), [windows](APP_WINDOWS.md), [read pages](READ_PAGES.md), [optimistic adds](OPTIMISTIC_ADD.md), [fixed arrivals](ARRIVALS.md), c6daa01 through 50e5aea | Return slowdown varied. Selective overlap and optimistic adds remain private options. Fixed arrivals did not reproduce the large fixed-VU query tail penalty, but overload prevented a matched high-rate verdict. |
| [Gateway count](GATEWAY_ARRIVALS.md) 0f1bbab and [Go slots](GATEWAY_PROCS.md) d7345d8 | At 200 adds/s locally, splitting increased read cost in both orders despite earlier closed-loop savings. Two slots helped the shared gateway. Keep this as a comparison control. |
| [Durable audit](DURABLE_AUDIT.md) dd28d90 and [partitioned checker](AUDIT_SCALE.md) eb140bd | SQL can commit before Ack. Check receipt fields, history, outcomes, totals and progress after drain. Partitioning bounds ordinary memory use at a scratch cost. Million-row results were synthetic. |
| [Addition](ONLINE_REBALANCE.md) de2939b and [partitioned history](PARTITIONED.md) ab95f2d | A recruited process held no data in the small window. Six partitions and longer observation showed four of nine sampled keys gaining a replica. Movement alone establishes no speedup. |
| [Drain](DRAIN.md) eea04a1, [stop](STOP.md) bbeed81 and [loss](LIVE_RECOVERY.md) 355167a | Verify evacuation before stop. Init changed signal handling. Exit 143 cannot prove graceful shutdown. The first unplanned run lacked final checks. The clean repeat cannot fill that gap. |
| [Replay](ERROR_PATHS.md) 1346f5b and [error overlay](ADD_ITEM_ERRORS.md) cee5b68 | Default HTTP 500 can mask exhausted stale or unavailable calls. Opt-in AddItem returns sanitized 409/503 for those controls. A lost committed response still gave 500. Neither status settles the write. |

## Offline minimum

From this directory, use Python 3.10+ with assertions enabled. These
commands need only checked-in files and the standard library. Historical
deployment and load recipes linked above are outside this minimum.

```sh
python3 -B -m unittest offline_test server_timing_test future_report_test
python3 -B app_budget.py
python3 -B online_report.py raw/online
python3 -B partitioned_report.py raw/partitioned
python3 -B drain_report.py raw/stop/live.log
awk '/^stage / {n++; calls+=$6} END {print n, calls}' raw/server-timing.log
awk '/^audit / {print $2, $3}' raw/server-audit.log
```

Expect ten tests, 16 measured stages and 1,379,710 calls. The four
audit totals include warm-ups. The first four pipe-separated values
must each equal the corresponding total and the final mismatch count
must be zero. Trace XML and per-process sync files are absent from
the checkout, so the summaries cannot regenerate the original joins.

## Integration check

Full discovery with local Node 22 (`python3 -B -m unittest discover -p '*_test.py'`)
passed 100 tests. Fourteen saved-log reports ran across the cycle,
read, arrival, gateway, placement and evacuation studies. With the
original local data and read-only DuckDB, [offline.py](OFFLINE_AUDIT.md#reproduction)
reproduced the correlations and retry gap above. No deployment was run.

For an optional smoke test use a fresh disposable checkout, cached Go
1.27.5 modules including binding 3ce230b69616, local Buf and patch,
an empty Docker config and a local Unix socket. Require cached arm64
urdr-fdb748 (b2c50fa27daf), disable host IP egress, monitor free space
and memory pressure and stop before free space falls to 12 GiB.
The build scripts use network-disabled containers. Apply once in order
because the last patch modifies the private binding.

```sh
set -eu
export GOPROXY=off GONOPROXY=none GOSUMDB=off GOTOOLCHAIN=local GOTELEMETRY=off
bash local-build.sh
bash future-build.sh
bash server-build.sh
for bin in check probed server sweep; do
  docker run --pull=never --network none --init --rm --memory=1536m --cpus=2 \
    -v "$PWD/.local/${bin/sweep/server}:/test:ro" -v "$PWD/.local/sync.so:/sync.so:ro" \
    urdr-fdb748 bash -ec '
      echo cart:trial@127.0.0.1:4500 >/tmp/fdb.cluster
      LD_PRELOAD=/sync.so fdbserver -C /tmp/fdb.cluster -p 127.0.0.1:4500 \
        -i 0000000000000001 -d /data -L /tmp -m 960MiB -M 128MB --cache-memory 128MiB &
      sleep 2
      fdbcli -C /tmp/fdb.cluster --timeout 15 --exec "configure new single ssd"
      if [ "$1" = sweep ]; then
        LOCAL_SWEEP=1 STAGES=1 TRACE_SAMPLES=1 /test -test.v -test.run=^TestLocalSweep$ -test.timeout=45s
        test -s /dev/shm/syncs
      else
        TRACE_SAMPLES=1 /test -test.v -test.timeout=45s
      fi' bash "$bin"
done
```

The Bash smoke test uses one disposable loopback FDB per invocation.
The baseline, future and server binaries passed 11, 12 and 12 top-level
tests respectively, including competing decisions and lost-response
replay. Each skipped five opt-in tests. The separate server sweep
produced transaction samples and sync records with zero reported
failures. No overlay conflict surfaced. This check excludes replicated
failover, live SQL delivery, full trace reconstruction and the repository
check, which can fetch dependencies.

## Next comparison

Use independent disks and hosts to separate storage from log roles.
Hold replication, sync, dataset age, key skew, gateway CPU, subscriber
lag and offered arrivals fixed. Alternate role layouts and include
uninstrumented controls. Compare completed adds, drops, errors, p95/p99,
aligned proxy and disk intervals and post-drain identity audits. Report
fixed-VU results separately. Shared VM scheduling and disk stalls can
move both waits together. A hot cart still serializes on one head.
Require placement evidence before counting new capacity and test host
loss separately before claiming cell isolation.
