# Storage crossover attempt on 2026-12-15 JST

> Historical record. For offline replay, use the recorded revision or
> `34d20af` for retired scripts. For new runs see [Fleet and SSM](../../tools/fleet/CAPACITY_FLEET.md).


**No capacity multiplier is available.** Only the two-holder screen
completed. It delivered 64.00 in-window successes/s at a 64/s offer.
The three-holder screen was interrupted before a placement proof or
audited stage reached the controller. There is no matched B result,
ascending sweep, reverse pair, saturation boundary or first bottleneck.
The earlier [misplaced B](CLI_CROSSOVER.md) cannot fill this gap.

## One Spot group

The experiment used revision `10c17a2`, its verified five-file
payload (`raw/capacity-transition/bundle.sha256`), unchanged task
and [original criteria](CAPACITY.md). The six pending offline checks
passed (`raw/cli-return/offline-six.log`) with a temporary HOME, empty
PATH, isolated standard-library Python and macOS network denial. The
local switch fixture was stopped during quiet admission before FDB
started. The admission container was removed. No timing changes,
implementation changes, extra group or replacement followed.

The public SkyPilot 0.14.3 CLI reported zero active clusters (`raw/cli-return/initial-status.json`).
One dry run and one real request used automatic cost-first location
selection. An inventory miss (`raw/cli-return/launch.log`) in eu-west-3c
preceded allocation in eu-west-3b. SkyPilot confirmed three Spot
c7i.xlarge machines (`raw/cli-return/group.json`) with 4 vCPUs, 8 GiB and
50 GB medium disks each and 25-minute autodown. Internal allocation
attempts are distinct from additional cluster submissions.

| Event | JST |
| --- | --- |
| Guard armed | 02:37:57.571 |
| Launch request | 02:37:59.334 |
| First 64/s stage started, including warmup | 02:41:31.398 |
| Three-holder configure marker job submitted to API | 02:43:20.137 |
| Controller initiated targeted down | 02:43:37.997 |
| Verified absent and TERMINATED | 02:43:48.347 |

The request history (`raw/cli-return/requests.json`), controller (`raw/cli-return/life.log`)
and watchdog (`raw/cli-return/guard.log`) show a single clock. Elapsed
time from arming through confirmation was 350.78 seconds. Refreshed
status (`raw/cli-return/removed.json`) and active requests (`raw/cli-return/api.json`)
were empty. The cost record (`raw/cli-return/verified`) reports 340 s
and USD 0.008160 compute, equivalent to USD 0.0288 per node-hour.
The USD 0.02 per node-hour ancillary allowance adds 0.005667, for
**USD 0.013827 incremental**. Rolling 24-hour estimates across all
SkyPilot intervals rose from 0.123583 (`raw/cli-return/cost.summary.json`)
to 0.137410 (`raw/cli-return/after.summary.json`) including extras.
Each pseudonymous row records nodes, full compute, full duration,
overlapping seconds and status after its label. The preflight (`raw/cli-return/dry.log`)
reserved 0.2019 against a conservative 0.96 prior, below USD 3.
Estimates exclude unreported usage, transfer and taxes.

## Two real holders

Rank 0 ran the cart App, proxy, Gateway, driver, SQL subscriber and
PostgreSQL 19. All ranks ran transaction processes. FoundationDB 7.4.8
used double SSD, three coordinators and three logs. The seed (`raw/cli-return/earlytwo-seed.gz`)
covered 65,536 carts. The driver (`raw/cli-return/earlytwo.log.gz`)
showed 14 boundaries before and after. All 128 sampled keys in each of
head, history and outcome used ranks 1 and 2 at both checks. All three
status snapshots showed full replication, 15 partitions and zero bytes
in flight. Both intended holders had positive read and write deltas.

| Rank | Stored bytes | Queried bytes | Mutation bytes | Queries | Mutations | Host busy | Busiest disk |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0 | — | — | — | — | — | 23.11% | 53.08% |
| 1 | 33,786,499 | 5,713,771 | 2,469,618 | 175,513 | 17,838 | 4.00% | 53.26% |
| 2 | 33,786,499 | 6,185,543 | 2,469,617 | 184,742 | 17,838 | 3.66% | 53.60% |

The reduced screen (`raw/cli-return/screen.json`) includes CPU by role.
FDB counter deltas span 10–49 seconds and include background work.
Warmup completed 640/640. The 40-second window delivered 2,560/2,560,
640 per ten-second bin, with p95 **11.819 ms**, p99 **13.742 ms** and
dispatch p99 1.054 ms. No busy, late, slow, pending or failed requests.
Mean ACK backlog was 2.1, 3.7, 2.4 and 2.2 with peak 6 and 206.674 ms
drain. The full audit found 68,736 confirmed carts, 68,736 SQL receipts
and 137,472 units. Committed and acknowledged counts both held at 68,736
before and after audit. Zero lost, invalid, unconfirmed or missing
after error.

## Last confirmed transition

All three ranks acknowledged shutdown (`raw/cli-return/stop-acks.log`).
The new generation reported matching listeners on all three ranks.
The API submitted job 5 (`raw/cli-return/setup-request.log`). The local
three-node configure-marker `sky exec` exited 255 despite successful API
submission. The follow stream (`raw/cli-return/handoff.log`) showed a
second database creation message and then a Ray report that rank 1 was
dead or unavailable. This proves neither the underlying cause nor the
ordering of the reported loss against teardown. A Spot interruption is
unconfirmed. Listener readiness and database creation cannot establish
the number of actual data holders. No B seed, preflight status, measured
window or settled audit was recovered.

## Offline replay

From this experiment directory at the saved commit, use Python 3 with
the standard library. The snapshot and independent follow stream each
yielded all 16 framed artifacts with identical bytes and validated
original digests (`raw/cli-return/frame-digests.json`). The archive
replaces private IPs with documentation addresses by rank and normalizes
home paths. Its own manifest covers the redacted copies. The original
private files remain ignored under `.local/urdr-width-1797269837` and
`.local/real-pair.oVMgnQ`. No sibling worktree or live service is needed.

```bash
set -euo pipefail
(cd raw/cli-return && shasum -a 256 -c SHA256SUMS)
python3 -IBS - <<'PY'
from pathlib import Path
from tempfile import TemporaryDirectory
import gzip, json, sys
sys.path.insert(0, str(Path.cwd()))
import capacity, capacity_cli as cli, capacity_report as report
a = Path('raw/cli-return')
with TemporaryDirectory() as temp:
    p = Path(temp)
    (p/'stop').write_bytes((a/'stop').read_bytes())
    for f in a.glob('*.gz'):
        (p/f.stem).write_bytes(gzip.decompress(f.read_bytes()))
    cli.check_placement(p, 'earlytwo')
    cli.ready(p, 'earlythree', int((p/'stop').read_text()))
    assert not (p/'earlythree.log').exists()
    log = (p/'earlytwo.log').read_text()
    assert cli.audit(log, [64]) is None
    row, = capacity.stages(log)
    hosts = [[json.loads(x) for x in (p/f'earlytwo-stats{i}').read_text().splitlines()]
             for i in range(3)]
    audit = json.loads(log.split('DURABLE ')[1].splitlines()[0])
    result = report.summarize(row, 'two', log, hosts, False, audit)
    assert result['qualified']
    assert json.loads(json.dumps(result)) == json.loads((a/'screen.json').read_text())
    print(result['measure']['Rate'], result['block_audit'])
PY
```
