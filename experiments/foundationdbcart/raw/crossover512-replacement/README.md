# The 512/s replacement stopped during the otelop version check

The three Spot hosts never reached the workload. Both holder counts,
per-host key traffic, moving bytes, success rates, latency, misses, errors,
backlog, SQL/ACK audits and the capacity ratio are unmeasured. No receiver
started and there is no original DuckDB, trace or metric from this group.

## What failed

The [first attempt](../crossover512-setup/README.md) had an empty
synchronized setup log. Its private setup output was lost. Nothing here
establishes which command failed on that earlier group.

The replacement ran the setup script from 64569bb. Job 1 printed
`SETUP_FAILED step=otelop-version exit=1 reason=unknown` to both
job.log (`job.log`) and synced-setup.log (`synced-setup.log`). This is
`mise exec -- otelop --version` after `mise install`. Before teardown
a read-only three-node SkyPilot exec matched selected error tokens in
the workdir setup.log files. loader.log (`loader.log`) preserves that
output with IP addresses removed. Ranks 0 and 1 reported missing
GLIBCXX_3.4.32 and GLIBC_2.38 symbol versions. Rank 2 only reported
its rank, so its individual outcome is unknown. No OS version or
complete dependency chain was collected. The receiver is assigned to
rank 2, but the install check runs on all three machines.

The staged install.sh and collector.sh were byte-identical to #222
(e74ade8). Both paths use mise install and check the otelop executable.
The FDB script also installs the FDB tools and checks k6. It now keeps
raw output private and sends only fixed labels, numeric codes and
restricted runtime version tokens to the normal SkyPilot job log.
The final version-token extraction was added after the run and verified
offline. A compatible runtime for the pinned otelop build is still needed
before another measurement. No operating system or binary was replaced.

## Clock and budget

UTC on 2026-12-15. The first request at 01:59:31.902 set the deadline
for both attempts. Its three hosts were gone by 02:02:34.026. A fresh
SkyPilot status returned zero active clusters and cost-report showed
the first group terminated. The automatic Spot dry run selected
eu-west-3c at about USD 0.06 per group hour. No AZ or region was pinned.
At the catalog maximum of USD 0.1146 per node-hour and USD 0.02 per
node-hour for disk and address, the first estimate plus the remaining
time cost at most USD 0.136646 under the stated model.

The second request at 02:10:05.409 carried 634 seconds into the guard.
The remaining 685 seconds before the work cutoff covered a planned 643
seconds for both 512/s blocks. The private copy used the 13-minute
autodown and 780 s run timeout, retaining 02:21:31 for stopping work,
02:24:31 for capture and 02:29:31 for removal. The group reached UP
with three c7i.xlarge Spot hosts. The normal log was saved at 02:11:50,
the synchronized copy at 02:12:09 and the diagnostic excerpt at 02:12:17.
The partial capture drain timed out with no run step. Targeted down
began at 02:12:37.164. Refreshed status was empty and both groups were
TERMINATED by 02:12:56.245, 804.34 s from the first request.

costs-after.json (`costs-after.json`) includes 161 reported seconds for
the replacement (USD 0.00284433 compute and USD 0.00268333 allowance).
Both groups together cost an estimated USD 0.011433. All 15 overlapping
rows in the last 24 hours totaled USD 0.18560117 with allowances. Taxes,
transfer and charges outside SkyPilot are unknown. No further launch.

## Local checks and restoration

The actual staged installer ran as an unprivileged user in the cached
Linux amd64 Ubuntu 24.04 image with a private home, official public
dependencies, the shared lock and the existing resource guard.
local-excerpts.log (`local-excerpts.log`) shows successful checksums,
all three mise installs and the otelop 3.1.0 version. The guard then
stopped the container at memory pressure 7.25 (limit 5). It was removed.
The last two commands, k6 version and the Python AESGCM import, passed
separately in a network-denied macOS sandbox with cached k6 2.4.0 and
auto-install disabled. The Linux setup did not run to completion.
No second VM pressure test or repository-wide check was run.

From experiments/foundationdbcart, the shell regression uses temporary
stand-ins and no remote commands. It verifies HTTP failure 22, mise
failure 7 and loader failure 1, including omission of a secret sentinel.
The first two checks passed on the deployed script. The third initially
failed with unknown and then passed on the updated bundle.

```sh
bash capacity_setup_test.sh
shellcheck -S warning capacity-node.sh capacity_setup_test.sh
(cd raw/crossover512-replacement && shasum -a 256 -c MANIFEST.sha256)
(cd .local/bundle && shasum -a 256 -c ../../raw/crossover512-replacement/current-bundle.sha256)
```

The ignored .local/setup-diagnostics.s0AlxZ directory preserves local
checks under host and the actual run under pair. Verify the latter with
`(cd .local/setup-diagnostics.s0AlxZ/pair/.local/bundle && shasum -a 256 -c ../../bundle.sha256)`.
The unmodified prelaunch plan and its original criteria are included.
The logged timestamps are from the controller. The life log removes
local paths and the plan removes trailing spaces. The budget guard uses
a conservative USD 0.96 prior floor. No account credentials or private
setup output are in this archive.

For an offline reconstruction without those ignored files, extract
64569bb in a separate directory. See CAPACITY_DAEMONS.md for the build
inputs. The executed payload used the first two blocks only, earlythree
and earlytwo, and replaced the single early `levels = [64]` with
`levels = [512]` in capacity.py and capacity_cli.py. The archive's
bundle.sha256 is for that run. The current default bundle keeps the
normal block sequence and rates. Do not rerun an expired controller.
