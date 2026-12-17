# Ubuntu 24.04 runtime check, 2026-12-15 UTC

No VM was launched. These are local compatibility checks and a SkyPilot
0.14.3 dry run. They provide no throughput or distributed placement data.

## Image and execution

The [previous loader failure](../crossover512-replacement/README.md)
required GLIBC_2.38 and GLIBCXX_3.4.32. The local SkyPilot AWS image
catalog listed 22.04 for all 25 entries of the default x86 CPU tag
`skypilot:custom-cpu-ubuntu-ray256`. It had no 24.04 tag. The experiment
now specifies `image_id: docker:ubuntu:24.04` without fixing a region,
zone or VM image ID. SkyPilot manages the container on the existing VM.
The experiment does not replace host libraries. The public tag can move.
The tested local linux/amd64 image was
`ubuntu@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391`.

The standard #222 path at e74ade8 omitted image_id, pinned the same
otelop 3.1.0 and ran the same version check on its receiver. It is
exposed to the same failure on that base image. It was not run or
modified here. Its database role would also require a non-root user
if moved to a root-default Docker image.

SkyPilot's installed provision/docker_utils.py uses host networking
and the image's default user. Its Docker command adds SYS_ADMIN,
SYS_RESOURCE, a FUSE device and unconfined AppArmor. The experiment
adds no privileges or host mounts. Inside Ubuntu, root installs the
runtime packages and stages only the supplied workdir in a private
directory. The workload and supervisor run as ubuntu with a clean
environment. The controller uses /home/ubuntu/width for markers and
runs Python as ubuntu to export the closed file. Each rank still needs
private inter-node connectivity, plus image and package registry access
during provisioning and setup. The local check used Docker's default
network for package retrieval and loopback for the services. Host
networking, the SkyPilot remote shell, image pull and three-node
connectivity remain unverified on real VMs.

## Local evidence

Two new assertions failed on the old image and control paths. All 59
isolated tests then passed, plus three setup failure cases and ShellCheck
at warning severity. Under the shared lock and existing guards, a cached
amd64 container on Docker Desktop used one CPU, 2 GiB and 192 PIDs.
Setup and shutdown (`local.log`) took about 79 s including 59 s for setup.
The actual 15-file bundle ran container-install unchanged. Both required
symbols were present. The run check replaced only the final Python
workload entrypoint in a disposable guest copy with a local probe.

The probe used UID 1000, ran TestSystemPlan and initdb, checked FDB
server and CLI versions and both Go executables' dynamic dependencies,
ran Gateway help and checked k6, mise and pitchfork. It simulated the
database and receiver roles on one machine. Real mise daemons started
PostgreSQL 19, otelop 3.1.0 and Collector 0.167.0. A SQL version query
succeeded. All three role counters appeared. After ordered shutdown
the receiver and Collector had flush markers, the database had no WAL
and encrypted export and restore were byte-identical. The container
was removed. Guard values and database hash (`observations.json`) and
[read-only query](read.sql) cover the 1,585,152-byte local database.

Metrics (`metrics.csv`) contain 21 host metric names and 1,785 points
from one logical receiver. No application traffic was generated. CPU,
memory and disk reflect the kernel views visible inside the container.
Process counters see its PID namespace. The filesystem scraper includes
the container root overlay only. It does not establish physical disk
headroom. NVMe-specific counters had no matching local device. The
private host network view on actual SkyPilot nodes needs verification.

## Planning and restoration

The dry run (`plan.log`) selected eu-west-3c, one head and two workers,
all c7i.xlarge Spot with 50 GB medium disks. SkyPilot showed about USD
0.06/h for compute. Its mapped catalog price was USD 0.0212 per node-hour.
For 30 minutes the estimate is USD 0.0318 compute plus 0.0300 disk and
address allowance, or USD 0.0618 total. At the catalog maximum 0.1146/h
per node the estimate is USD 0.2019. Tax, transfer and unreported charges
are excluded. Refresh actual prices and the rolling day before a new run.

For a separately authorized three-host run reserve 22 minutes through
work, three for capture and five for removal, all from one request.
Budget 100–150 s for provisioning plus unmeasured container startup,
about 60 s for setup, and two blocks of 40 s startup and seed, 48–96 s
placement, 55 s load and audit and 48 s control. That is 542–688 s plus
container startup, retries and overruns before capture. The two audited
512/s blocks require the private rate change described in the previous
attempt. The normal sequence and rates were left unchanged. The complete
boundary sweep and repeats may exceed the work window.

From experiments/foundationdbcart, follow CAPACITY_DAEMONS.md for the
locked build and offline suite. Check the payload and rerun the local
failure regression with the following commands.

```sh
(cd .local/bundle && shasum -a 256 -c ../../raw/capacity-noble/bundle.sha256)
bash capacity_setup_test.sh
(cd raw/capacity-noble && shasum -a 256 -c MANIFEST.sha256)
```

The ignored .local/noble.PcA6HR holds the private host.sh and guest/
probe, full logs, staged copy and urdr-results/otelop.duckdb. The local
probe used lock.py and .local/guard-transition.py around host.sh with
the absolute private directory argument. Reuse only under the original
resource limits with a fresh directory, cached image and dependency
access. The archive preserves summaries and SHA-256 checks, not the
machine-local database or tools. The regular CLI plan command without
a launch flag uses the standard dry run and may contact cloud services.
