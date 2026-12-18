# Storage handoff verification after the interrupted CLI crossover

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


The [recorded crossover](CLI_CROSSOVER.md) at `f64be9e` provides one valid
two-holder screen and no valid three-holder screen. This change exercises
the handoff offline. No new cloud requests, price refreshes, timed load,
saturation estimates or changes to application settings were made.

## Why the old screen ran

* Both worker storage processes failed to bind 4501 during early B. The
  server tails (`raw/cli-crossover/second/storage.log`) identify the address
  conflict. The previous owner and its lifetime were never recorded.
  The two subsequent missing PIDs in the failure log (`raw/cli-crossover/second/failure.log`)
  are consistent with failed starts.
* The earlier shell backgrounded each server, saved a PID and accepted a
  missing process on stop. It waited for a procfs path to disappear. It
  never proved listener ownership or port release. Each rank could advance
  immediately after its own stop. Every phase reused 4500 and 4501.
* In B the surviving holders were rank 0 storage and rank 1 transaction.
  The last placement status (`raw/cli-crossover/second/earlythree-pre7.gz`)
  and owner samples (`raw/cli-crossover/second/earlythree.log.gz`) agree.
  Eight unsuccessful checks fell through to App startup. The Go driver
  logged the owners, and the controller checked durability before release.
  Only offline reduction rejected the width. The two successful SQL and
  ACK reconciliations establish correctness for those two screens.
* During the following A, both worker storage logs show a join. The head
  hit the 25-second configure timeout. Exit codes 137 on the workers
  followed SkyPilot cleanup. The logs do not establish the coordinator
  state at timeout, a second port collision, or a provider interruption.
  The timeout stays unchanged.

## New admission and evidence

Each phase gets a database identity containing the phase and work deadline,
new data directories and a distinct pair of ports from 4500/4501 through
4510/4511. Rank 0 retains the same App, Gateway, proxy, driver, PostgreSQL
and subscriber roles. The controller still uses the public CLI and the
same three-rank Spot task. The historical single-container shell paths
are limited to the local database named postgres.

1. Each rank checks that its addresses can be bound, starts direct child
   processes and matches the listener inodes in Linux procfs to those
   children. A PID file only labels telemetry. Rank 0 waits for the
   controller to receive all three matching ready records and issue a
   configure marker. The controller ties them to the job's original
   deadline and the same ordered hosts across phases.
2. After configuration and seed, allow 48–96 seconds for settlement.
   Reject exhausted attempts. Require a fresh status for the intended
   cluster, all process endpoints, expected classes and localities, three
   coordinators and logs, healthy double SSD, two replicas, multiple
   partitions, no in-flight movement and at least 3,000,000 bytes per
   intended storage process. The driver reads actual head, history and
   outcome keys before its first stage. Each sampled key must have two
   distinct replicas. All three families must be represented, and their
   union must cover exactly the intended storage endpoints. A single
   family may occupy a subset. Repeat on workload keys before the audit.
3. The node, controller and restored CLI sweep reducer check the admitted
   generation, processes and storage IDs at 10, 30 and 49 seconds of each
   rate. Timestamps must advance and fall within eight seconds of their
   samples. Every intended holder needs positive query and mutation count
   and byte increments over that interval, without counter regression.
   These counters include background work. They cannot establish equal
   traffic or exclude a transient move between samples. The original
   dispatch, throughput, latency, backlog, drain and full audit rules
   remain in force. An audit alone cannot qualify a placement.
4. After evidence reaches the controller, a three-node release waits
   for each rank to reap its own children and check port release.
   Child handles support termination, bounded wait and kill fallback.
   The controller requires one matching STOPPED record per rank before
   issuing a separate go marker. Absent, stale or duplicated acknowledgements
   abort the handoff. Six configure and release steps plus five transitions
   take 17 short CLI jobs. A failed handoff triggers the existing targeted
   teardown, without a replacement.

## Next independent comparison

One group of three identical AWS Spot c7i.xlarge machines, 50 GB medium
disks each, automatic SkyPilot location selection. Keep the same group
throughout both screens and ABBA. No additional allocation was made.
The saved budget (`raw/cli-crossover/budget.json`) quotes USD 0.0212 per
node-hour and a catalog maximum of 0.1146. The last c7i allocation (`raw/cli-crossover/first/verified`)
implies 0.0318. Three nodes for half an hour at those rates cost 0.0318,
0.1719 or 0.0477 respectively in compute. Including 0.02 per node-hour
for ancillary costs gives **USD 0.0618, 0.2019 or 0.0777** respectively.
The most recent c6a allocation (`raw/cli-crossover/second/verified`)
implies 0.0486 per node-hour and a half-hour total of 0.1029 with extras.
It is a historical reference only. Adding the c7i reserve to the earlier
conservative daily allowance of 1.0021132 gives 1.2040132. Recheck the
rolling 24 hours and actual plan against USD 3 before any authorized
request. Transfer, taxes and possible internal failover overlap are unknown.

| Component | Seconds within the single clock |
| --- | ---: |
| SkyPilot launch including provisioning, previous CLI requests | 99–146 |
| Six placements, excluding status command runtime | 288–576 |
| Two 64/s screens, eight ascending rates and four or six descending rates | 700–800 |
| 17 control jobs projected from the old 7.7–9.0 s exec calls | 131–153 |
| Remaining within 1,500 s for setup, six seeds, polls, audits, drains and other work | 282 at best, deficit of 175 before extras at worst |
| Cleanup reserve including verification | 300 |

Operation times can overlap. The table conservatively adds them. The
work cutoff stays at 25 minutes, backup cleanup at 26 and final deadline
at 30 minutes from the first request. The early pair comes first.
Completing ABBA is possible only under favorable timings. A missing
boundary or reverse window leaves the multiplier unresolved.

## Local results and limits

The tests preceded implementation. Five Python admission and handoff
tests initially failed on missing functions. The Go red build (`raw/capacity-transition/owner-red.log`)
also failed on the missing owner validator. The isolated rebuild (`raw/capacity-transition/build.log`)
passed TestCapacityOwners. The 36-test run (`raw/capacity-transition/unit.log`)
passed with an empty PATH except for the fake CLI, tmpfs HOME, hidden
SDKs and blocked socket creation. It exercised all six simulated phases,
an incomplete barrier, stale generation, missing traffic, wrong ownership,
archived A and B, timeouts and targeted cleanup. Three extra tests
for configure failure, restored readiness and a stale admission timestamp
were added afterward, along with the existing three-test crossover replay
in the test command. A separate admission check (`raw/capacity-transition/unit-admission.log`)
stopped at 7.68% full memory PSI before that expanded suite started.
No retries. The production scripts and Go sources in the staged bundle
did not change after the passing run. The full repository suite was
outside the isolated verification.

The local fixture (`capacity_switch_local.py` at 7c0dc7a) used the same FDB children
and application services as the task, three loopback addresses in one
amd64 container limited to 3 CPUs and 5 GiB, and PostgreSQL 19 over a
temporary Docker volume with a Unix socket. Both containers had external
networking disabled. The first fixture preflight made a too-strict check
for the absence of even down interfaces and exited before launching FDB.
The corrected check accepts only loopback and down interfaces, matching
the isolated unit test. The only database run used the shared lock,
60 s below 1% full memory PSI before starting, and sampled the host and
Docker VM about every two seconds. It deliberately occupied worker port
4501 and supplied a stale PID pointing at the test itself. The conflict
was rejected, the foreign socket and process survived and the owned
transaction port was released.

| Fresh database | Ports | Result |
| --- | --- | --- |
| A screen | 4500/4501 | 32,217,750 bytes each on ranks 1 and 2, 16 boundaries, App ready, five FDB children reaped |
| B screen | 4502/4503 | 28,488,000 / 16,474,000 / 19,473,500 bytes on ranks 0 / 1 / 2, 16 boundaries, App ready, six FDB children reaped |
| Following A | 4504/4505 | Configure returned successfully, schema created and 65,536 carts seeded. Resource stop before placement verification |

The fixture log (`raw/capacity-transition/switch.log`) shows two expected
negative probes. Each supplied wrong owner addresses and failed before
any timed stage. Both matching probes confirmed 65,536 committed and
acked, zero outstanding and 128 keys per family. B history mapped 22,
87 and 19 samples to pairs 0+1, 0+2 and 1+2 respectively. The real
handoffs ran serially on one machine. The fake CLI tested distributed
synchronization separately. Only replay and synthetic tests exercised
scored read/write deltas and full audits. This run generated no new
capacity or SQL audit results.

The monitor (`raw/capacity-transition/pressure.log`) stopped the fixture
at 6.03% full memory PSI, above the existing 5% cutoff. The last vector
lists host free KiB, host free percent, VM available KiB, VM full memory
PSI avg10 and VM free disk KiB. Both fixture containers and their volume
were removed and verified absent. The following A had no final stop
receipt. There was no pressure retry. The archived logs omit local paths,
cleanup IDs and trailing spaces.

## Restore and verify

Use this local commit in the verdict checkout. From the experiment
directory check the retained files without contacting any service.

```sh
set -eu
(cd raw/capacity-transition && shasum -a 256 -c SHA256SUMS)
(cd .local/capacity && shasum -a 256 -c ../../raw/capacity-transition/build.sha256)
(cd .local/bundle && shasum -a 256 -c ../../raw/capacity-transition/bundle.sha256)
for f in capacity.py capacity-monitor.py capacity-node.sh; do cmp "$f" ".local/bundle/$f"; done
for f in gateway systemtest; do gzip -dc ".local/bundle/$f.gz" | cmp - ".local/capacity/$f"; done
```

The ignored bundle contains exactly those five regular files. The two
binaries match the copies used by the fixture. The previous bundle and
build are retained under `.local/gen-build.nSXEUM/previous`. No sibling
worktree is required. Git preserves sources, tests, reports, checksums
and selected logs. It does not preserve the private assets, compiled
outputs, previous bundle, Go caches, Docker images or the existing
shared lock. A fresh checkout needs the [offline build and staging
inputs](CAPACITY_CLI.md). The verified build used only cached modules,
FDB 7.4.8 with the pinned binding, a temporary copy of allowed source
files and Go 1.27.5 on Linux amd64, without a real HOME or host socket.
Use gzip with `-n` for staging. Compare unpacked hashes separately if the
compression tool differs. The unrelated ignored web modules and coverage
file were left alone.

For a future separately admitted verification, use the isolated unit
procedure in [CAPACITY_CLI.md](CAPACITY_CLI.md). The exact local fixture
and guard commands below are retained for reproducibility only. Do not
resume the pressure-stopped trial. They require the pre-existing shared
lock, the cached images named by the scripts, macOS host memory tools,
Docker Desktop and the matching cached assets and binaries. The guard
uses a fresh private directory for its own container IDs.

```sh
set -eu
test -f "$LOAD_LOCK"
export DOCKER_CONTEXT=desktop-linux
dir=$(mktemp -d "$PWD/.local/test-switch.XXXXXX")
archive="$PWD/raw/capacity-transition"
python3 -IBS lock.py env PYTHONPATH="$PWD" python3 -BS "$archive/guard.py.txt" "$dir" \
  bash "$archive/run.sh.txt" "$dir" "$PWD/.local/capacity" >"$dir/guard.log" 2>&1
```

Before another independent run, confirm the expanded suite and the
remaining A placement under acceptable resource conditions. The new
CLI barriers, elapsed times and outer cleanup still need independent
host validation. A complete result needs both audited screens, full
ABBA and repeatable saturation under the original criteria.
