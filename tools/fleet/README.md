# Distributed load tests on EC2 Spot

Run from the repository root. Build the developer CLI once with
`mise run build:fleet` and rebuild it after changing the tool. Run
`bin/fleet help` for commands. The regular `mise run build` only builds
the public tools. Both `bin/fleet build` and `bin/fleet launch` compile
the Linux agent and selected workload from the current checkout.
Planning and recovery do not require Go. The Go controller uses AWS SDK for Go v2,
SSM Run Command and the Session Manager plugin. The Linux Go agent
supervises each host. Both workloads use the same planner, transport,
deadline and teardown. No Python interpreter, AWS CLI, SSH or S3 is required.

## Local checks

Use Go and mise from the repository, Bash, ShellCheck and Node. Use the
existing persistent host lock for shared machines. Set LOAD_LOCK to its
absolute path. On a dedicated controller omit the lock wrapper. The optional smoke
needs otelop 3.2.0 and DuckDB with `-no-agent -readonly -json`. It starts
a private receiver on loopback, sends synthetic OTLP, stops it, copies
its closed DuckDB through a local stream and queries the copy. Tests use
in-memory services and a loopback SDK endpoint. These test no live IAM,
AMI, systemd services, SSM tunnel, Spot capacity or teardown.

Building the FoundationDB workload needs Docker with a cached
`golang:1.27.5` amd64 image and FDB_AMD set to the absolute directory
holding `foundationdb-clients_8.0.1-1_amd64.deb` and `fdbserver.x86_64`
from [8.0.1](https://github.com/apple/foundationdb/releases/tag/8.0.1).

```sh
test -f "$LOAD_LOCK" || exit 1
mise run build:fleet
go build -o bin/fleet-lock ./tools/fleet/lock
FLEET_SMOKE=1 bin/fleet-lock mise run test:fleet
bin/fleet-lock bin/fleet build
```

## PostgreSQL cart workload

Copy [cart.json](cart.json) and set LOAD_CART to its absolute path to
change the defaults. Use one DB host and at least one App and K6 host each. Set
Otelop.Count to zero to disable telemetry or one for a dedicated receiver.
Choose supported x86 c or m instance types per role. The DB host runs a fresh event database and a separate reports database. Only DB and App receive a random per-run password in their
private bundles. Treat the run directory as sensitive even after aborts.
App replicas share the event database. Each k6 generator waits at a
barrier and drives [cart.js](../../tests/load/cart.js) at each VUs level for Duration
with a five-second gap. Mode accepts cart, aggregate or await.
CommandIDs enables retry identities. Sample controls trace sampling.

Require a successful exit and one nonempty summary with zero failed
checks per generator in run.log. With telemetry enabled, require
urdr-load spans and metrics and six host metric groups on every host
covering at least 90% of seconds with three seconds of edge tolerance.
Small samples and short runs can fail these checks. Preserve nodes.json,
cart.json, plan.json, the closed otelop-0/otelop.duckdb and telemetry.json.

## FoundationDB workload

The FoundationDB driver's `drive` command scatters cart IDs by default.
Set a stage's `Carts` to a positive number to cycle through that many
carts, or pass `-carts` to the driver. Use 1 to concentrate all writes on
one cart. Each operation has a separate ID, including warm-up and seed
operations. All stages on the cluster share a source derived from its
cluster identity. The first stage requires an empty log and every stage
requires the original epoch. Repeated carts require deterministic IDs.

For a separate Unique trial, set the stage's `Claimants` to the number of
consecutive operation slots sharing a value. Set it to 1 for distinct
values or 67108864 for a single value. This stage needs a fresh cluster,
distinct deterministic cart IDs and no later stage reusing the cluster.
Seed and warm-up carts make no claims. The App traces `CommitAtomic`.
The audit looks up the owner of each contested value after the load
and checks every conflicting attempt for an unexpected decision.
`ClaimValues` counts winners and `Conflicts` counts losing attempts.
These conflicts are expected. Other errors fail the trial. Keep these
results separate from ordinary delivery measurements.

Pass `-time-ids` to generate a UUIDv7 with `urdr.NewID()` when sending each
command. With `-placement`, the driver reports the storage teams holding
the last 512 sampled carts, the latest log row, counter and subscriber lane
of each active shard, and the shared audit key after delivery catches up.

`bin/fleet launch --scenario fdb` measures AddItem through the
[FoundationDB client](../../docs/FOUNDATIONDB.md) in the stages of
[fdb.json](fdb.json). Copy it and set LOAD_FDB to its absolute path to
change them. The run answers whether throughput grows when storage, Apps
or commit roles are added, so every stage states all three.

| Field | Meaning |
| --- | --- |
| Log, Storage | Count and Type of the FoundationDB hosts and the fdbserver processes of each class on every host. Log hosts run transaction and stateless processes, storage hosts only storage. The first three log hosts coordinate. |
| App, Driver, SQL | Hosts of the command service, of the load generator, and of PostgreSQL with the subscriber that writes receipts. |
| Telemetry | The role (`driver` or `sql`) whose host also runs the otelop receiver. |
| Ports | One port per fdbserver process on a host. All must be open within the security group. |
| Redundancy, Engine | `configure new` arguments, such as `double` and `ssd`. |
| Stages | Name, the Storage and App hosts in use, the recruited Logs, CommitProxies, GRVProxies and Resolvers, the Lanes (commands in flight at most) and the Rates in commands per second, one window each. Keep Lanes equal across stages and above the highest rate times its expected latency. Otherwise the lanes and not the cluster limit a window, and stages cannot be compared. Reuse keeps the previous stage's cluster and data and only changes role counts. |
| Seed | Carts created on a new cluster before any load. |
| DataDir | Mount point of the instance store on log and storage hosts. |
| Window, Settle, Drain | Length of a measured window, the longest warm-up, and the longest total wait for the subscriber in one stage. |
| Deadline | Time from the first request to forced termination, at most one hour. Validation rejects stages that do not fit. |
| Sample | Trace sampling ratio. |

Log and storage types need an NVMe instance store. Installation formats
the first one with ext4 and mounts it at DataDir with `noatime,discard`.
FoundationDB then never writes to the network root volume. A host without
an instance store fails the installation.

The driver host conducts the run. It publishes which cluster exists and
whether the stage serves, and every other host runs exactly the
processes its role has in that state. For each stage the driver

1. starts the stage's fdbserver processes and configures the database,
2. waits until the cluster is healthy and reports exactly the configured
   classes and role counts, and keeps that status as `pre-NAME.json`,
3. starts the Apps and the subscriber, and seeds a new cluster,
4. warms up at the first rate until every storage process takes at least
   a quarter of the mean write rate over three samples with a steady
   shard count, or until Settle,
5. sends each rate for one Window as an open loop: a command leaves when
   it is due and a lane is free, and commands still unsent when the
   window ends count as Unsent,
6. waits after each window for the subscriber, while the stage has
   Drain left, and
7. compares every answered command with the receipts in PostgreSQL.

A stage records what goes wrong and carries on: commands that fail or
stay unsent, a status the cluster cannot give, a subscriber that falls
behind. A stage that cannot start or whose driver stops is recorded as
Failed. Stages reusing its cluster are skipped and the next new cluster
is measured all the same.

A small database lives on one storage team. Without the warm-up, added
storage hosts would hold no data and the stage would measure nothing.

### Results

`results.json` holds one entry per stage with the warm-up (Gate), every
window and the receipt audit. A window reports the commands Offered,
Sent, answered InWindow or Late, and Failed, the rate answered within
the window (PerSecond), and microsecond latencies: Total from the due
time, Wait before sending and Serve for the request. Failure says why
the run as a whole does not count:

- a stage failed or a window is missing, or a command failed,
- the warm-up ended at Settle before storage shared the load,
- the subscriber had not caught up, so the receipts are unconfirmed, or
- an answer has no receipt (Lost) or a receipt matches no answer (Invalid).

After each window the driver copies its attempts to PostgreSQL, including
unsent slots, response errors and the separate replay check. A new stage
uses this ledger to recover the operation numbers. The result field
Carts counts slots offered so far, including unsent slots and excluding
retries. Unanswered counts operations resolved from stored decisions
after an answer was lost. A missing decision stays unconfirmed. The ordinary
workload expects every submitted AddItem to succeed.

Drain reports the first observation of completion, its Unix time in
microseconds, the previous incomplete observation and the polling interval.
Each observation reads all shards at one read version. Ends lists the
committed counts per shard. Acked excludes parked events. On timeout,
Committed minus Acked gives the backlog, Oldest identifies the oldest
pending event and Unconfirmed counts operations still missing a decision.
The audit matches each command to its log position, cart and version and
compares those events with the receipts and the item count, quantity and
latest version per cart. Redelivered counts extra calls for the same
position. Only its first receipt updates the cart totals.

Stages listed before the failure stay valid on their own terms. Read
Gate.Settled and Audit per stage. The controller copies the driver's
evidence to `progress/` every minute, so a reclaimed driver host loses
the stage in flight and keeps the earlier ones.

The driver's directory also holds `status/STAGE-TIME.json`, a cluster
status sample every five seconds of a window and after every warm-up
step. Use them for per-process load. The closed
`otelop-0/otelop.duckdb` holds host metrics of every rank, App spans
with the [transaction timings](../../docs/FOUNDATIONDB.md#where-a-decision-spends-its-time)
and `urdr.fdb.client.busyness`. `bin/fleet inspect` requires all three
in every measured window and writes telemetry.json.

### Rehearsal

```sh
OUT=$(mktemp -d) FDB_ARM=/absolute/arm64/assets bin/fleet-lock tools/fleet/rehearse.sh
```

This runs every host's agent of [rehearse.json](rehearse.json) in one
container, each on its own loopback address, with real fdbserver,
PostgreSQL and workload processes. It covers a new cluster, a window
beyond what the lanes can send, a reused cluster with changed role
counts, the warm-up, the audit and shutdown,
and checks the evidence like a paid run. A stub receiver counts the
exported spans and metrics. `FDB_ARM` holds
`foundationdb-clients_8.0.1-1_aarch64.deb` and `fdbserver.aarch64` from
the [8.0.1 release](https://github.com/apple/foundationdb/releases/tag/8.0.1).
It also needs cached `golang:1.27.5` and `postgres:19.0` images. It says nothing about
performance, instance stores, SSM or Spot.

## Preparation

* Use a trusted Linux or macOS controller, synchronized clocks, current
  session-manager-plugin and, when collecting telemetry, DuckDB.
  Choose an explicit AWS_PROFILE
  with native SDK credentials. Check identity and grants independently.
* Create the shared stack below or supply a **numbered** launch template
  version in each permitted commercial AWS region. Use a clean Ubuntu 24.04 amd64 AMI,
  systemd, the ubuntu user, Bash, curl, dpkg-deb, systemd-socket-activate, an enabled current SSM agent,
  IMDSv2, an SSM instance profile, and a 50 GiB encrypted gp3 root disk
  with DeleteOnTermination. Use no key pair, extra volumes, startup
  workload, termination protection, fixed subnet, AZ, network interface,
  market or placement group. Reserve the UrdrRun tag for this tool.
  Inspect templates and effective permissions beforehand. Only the explicit
  setup commands manage IAM roles and security groups.
* Use one subnet per AZ in the same isolated VPC in each region. Allow
  private TCP within a dedicated security group on 4500–4501, 8700 and
  8080 (FoundationDB processes, cart Apps and the subscriber), 8401
  (FoundationDB Apps), 4317 (OTLP), 55432 (PostgreSQL) and 17654 (k6
  barrier and the driver's desired state).
  The experiment has unauthenticated peer services. Allow no public
  inbound traffic. Allow DNS, time sync, SSM/ssmmessages and required
  regional endpoints and HTTPS downloads for the pinned
  tools from GitHub and mise sources. Verify the requested Spot vCPU quota (64 for the default fdb.json), SSM command and concurrent session quotas, and existing EC2
  Spot service-linked role. An [instant Fleet](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/ec2-fleet-prerequisites.html) does not need the Fleet service-linked role. Check the account, region policies,
  rolling spend and idle state independently before every launch.

### Permissions to arrange in advance

* The operator needs EC2 DescribeSubnets, DescribeSpotPriceHistory,
  GetSpotPlacementScores, CreateFleet, RunInstances, CreateTags,
  DescribeLaunchTemplateVersions, DescribeInstances, DescribeFleets,
  DescribeVolumes, DeleteFleets and TerminateInstances, plus access to
  the template, AMI, security group, subnets and encryption keys. Allow
  iam:PassRole only for the instance profile role and Scheduler execution
  role with the appropriate target services.
* Permit scheduler:CreateSchedule, UpdateSchedule, GetSchedule and DeleteSchedule for
  the default group's urdr-* names. The Scheduler role trusts
  scheduler.amazonaws.com and can call ssm:StartAutomationExecution on
  AWS-TerminateEC2Instance, pass the Automation role to SSM and call
  ec2:TerminateInstances on tagged experiment instances. The Automation
  role trusts ssm.amazonaws.com and needs tag discovery, instance describe,
  status and termination access. Constrain trust to the account and
  schedule group or automation execution. Restrict termination to this
  dedicated environment and UrdrRun tags. Verify these grants with the
  account owner. Scheduling success alone does not test delivery.
* For the operator allow ssm:DescribeInstanceInformation, SendCommand
  (AWS-RunShellScript), GetCommandInvocation, StartSession
  (AWS-StartPortForwardingSession), TerminateSession and
  ssmmessages:OpenDataChannel for the appropriate documents, tagged
  nodes and own sessions. Use AmazonSSMManagedInstanceCore or equivalent
  on nodes. Run Command executes as root. Keep secrets out of commands.
  For incident inspection also allow SSM Automation execution reads.

## Shared resources

For both workloads, set `LOAD_POOLS` to a private JSON file. Use one
entry per region with an existing VPC, its subnets and a trusted regional
AMI with root device `/dev/sda1`. Replace all placeholders.

```json
[
  {
    "Region": "REGION",
    "Vpc": "vpc-REPLACE",
    "Image": "ami-REPLACE",
    "Subnets": ["subnet-FIRST", "subnet-SECOND"]
  }
]
```

```sh
export LOAD_POOLS="$HOME/.local/pools.json"
bin/fleet create  # once, before the first plan
bin/fleet plan    # read the stack outputs and estimate prices
# Run as many approved trials as needed using the same file.
bin/fleet delete  # only when retiring the shared resources
```

Review [stack.yaml](stack.yaml) before creation. Each CloudFormation
stack named `urdr-load-<vpc-id>` owns three IAM roles, an instance
profile, a peer-only inbound security group with default outbound access
and a launch template. Neither command launches instances or changes the
VPC, subnets or AMI. Reserve the UrdrRun tag for these tests across the
account. Both termination roles can terminate matching tagged instances
in their region. Keep the default Scheduler group under trusted control.
See the AWS trust guidance for [Scheduler](https://docs.aws.amazon.com/scheduler/latest/UserGuide/cross-service-confused-deputy-prevention.html)
and [Automation](https://docs.aws.amazon.com/systems-manager/latest/userguide/automation-setup-iam.html).

Grant CloudFormation DescribeStacks for planning and launching. Setup
also needs CreateStack and DeleteStack, permission to manage and tag the
template resources including IAM policies and role attachments, and the
EC2 reads for parameter validation. Creation acknowledges CAPABILITY_IAM.
Deletion needs EC2 DescribeInstances and Scheduler ListSchedules and
GetSchedule. Use a separate setup profile if needed in the same account.

Creation reuses a matching stack without updating it. Keep the original
file for deletion. Both commands check the management tag, VPC and AMI.
Deletion targets the stack ID and refuses while instances use its group
or a urdr-* deadline uses its Scheduler role. Serialize setup, deletion
and trials across operators. These checks cannot exclude concurrent launches.
Each region is processed separately with a 15-minute wait. On failure,
inspect stack events and retry with the same file. Earlier regions remain
in place. Delete a rolled-back stack before recreating it. Deleting an
absent stack succeeds. Trial cleanup leaves shared resources intact.

## Externally managed pools

To supply your own infrastructure, skip both setup commands. They reject
files containing external pools.

Create a private `$HOME/.local/pools.json` array with one entry per approved
region. Substitute real values for every placeholder.

```json
[
  {
    "Region": "REGION",
    "Template": "lt-TEMPLATE",
    "Version": "1",
    "Subnets": ["subnet-FIRST", "subnet-SECOND"],
    "SchedulerRole": "arn:aws:iam::ACCOUNT:role/SCHEDULER",
    "AutomationRole": "arn:aws:iam::ACCOUNT:role/AUTOMATION"
  }
]
```

## Region selection

Run `bin/fleet regions --scenario fdb` for the FoundationDB workload or
`bin/fleet regions` for the cart workload. This reads AWS without provisioning. No pool file is
required. With LOAD_POOLS set, configured regions use those subnets. Other
regions use available default subnets with automatic public IPv4 assignment
for discovery only. Inspect connectivity, AMI and permissions before setup.

```sh
bin/fleet regions --scenario fdb > regions.json
jq '.Selected, .SetupRequired, (.Regions[] | {Region, Score, Breakdown, EstimatedUSD, Excluded})' regions.json
```

Keep the output private. All three commands (`regions`, `plan`, `launch`)
refresh the same ranking. Use **Selected** as the only region decision.
Regions are ordered by descending Score, then by region name for ties.
If the winner needs setup, plan and launch report SetupRequired and stop.
No lower-ranked region can replace it. Launch saves the ranked array in
plan.json with the selected region first. Results may change between calls.

In addition to the operator permissions above, allow sts:GetCallerIdentity,
ec2:DescribeRegions, DescribeAvailabilityZones, DescribeInstanceTypeOfferings,
DescribeInstanceTypes, DescribeSpotInstanceRequests and
servicequotas:GetServiceQuota. The controller scans each enabled region
separately and lists every available standard AZ. A zone needs all selected
types, Linux/UNIX Spot prices and a subnet with enough IPv4 addresses for
the whole workload. One such AZ suffices. A region needs enough Standard
Spot vCPUs after subtracting pending and running Standard Spot hosts at
their default vCPU counts. This estimate cannot reserve quota or account
for concurrent requests. Excluded contains the reason for each rejection.
A failed required regional read excludes the region and keeps its error.

### Score out of 100

This is a relative ranking heuristic. It does not estimate completion
probability. Breakdown reports the following points.

| Component | Calculation |
| --- | --- |
| Price | 40 times the lowest eligible SpotHourlyUSD divided by this region's SpotHourlyUSD |
| Placement | 30 times the mean eligible AZ placement score divided by the highest eligible AZ score across all regions. Missing scores count as zero. An all-zero set earns zero. |
| History | Zero if any matching interruption was observed. Otherwise 10 with observed user terminations or 5 for unknown history. |
| Advisor | 10, 7.5, 5, 2.5 or 0 for the five ascending interruption bands, using the worst requested type. Missing, undated, future or older than 30 days earns 5. |
| Diversity | 0, 3.33, 6.67 or 10 for one, two, three or at least four eligible AZs respectively. |

Each component is rounded to hundredths before summing. SpotHourlyUSD
is the highest hourly compute quote across eligible AZs for the full fleet.
EstimatedUSD uses SpotHourlyUSD plus
USD 0.02 per host hour for incidentals, for the workload's deadline: one
hour on cart and Deadline on FDB. Network, taxes, scheduling and lifetime may add cost.
There is no spending cap.

Zones expose raw AWS [placement scores](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-placement-score.html)
for the full count and type list. Fewer than three types can yield low
scores. Placement describes acquisition potential. It cannot predict
interruption or guarantee an exact mix. ScoreError records a failed read.

[Spot Advisor data](https://spot-bid-advisor.s3.amazonaws.com/spot-advisor-data.json)
includes a regional Linux band per type. AdvisorModified uses HTTP
Last-Modified. Check AdvisorStatus before interpreting any band.
[Spot request statuses](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/spot-request-status.html)
are observed across the account for the requested types. Capacity, price
and service terminations count as interruptions. User terminations can
include short or failed tests. Counts are per instance, not independent
trials. The private local cache under
`${XDG_DATA_HOME:-$HOME/.local/share}/urdr/load-tests/spot-history/ACCOUNT`
deduplicates by request ID per region and keeps 30 days by status update
time. It cannot recover requests that disappeared before the first scan.
HistoryStatus distinguishes unknown from observed outcomes.

## Planning and spending

```sh
export LOAD_POOLS="$HOME/.local/pools.json"
bin/fleet plan
```

Only after spending approval, generate one ID and record it with the approval.

```sh
export LOAD_RUN=$(openssl rand -hex 16)
echo "$LOAD_RUN"
bin/fleet-lock bin/fleet launch
```

A launch refreshes the plan and picks the first region once. One
[instant Fleet](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instant-fleet.html)
per distinct type requires the full count of that type, all Spot, with
unit weights and a single AZ. The first request uses capacity-optimized
allocation over all eligible subnets. Subsequent types must fit the
chosen subnet. Any shortfall aborts the entire run. No replacements or
automatic region fallback. Use one controller per reservation. Keep
the exclusive directory under
`${XDG_DATA_HOME:-$HOME/.local/share}/urdr/load-tests/urdr-$LOAD_RUN`.
[CreateFleet](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_CreateFleet.html)
tokens use the run name with a group suffix after the first request.
Never repeat an ambiguous launch. Different IDs, regions or discarded
state bypass duplicate protection.

The controller sends a throttled request again, up to five times with
growing waits, because it never ran. A request that failed in transit,
met a server error or stalled for 15 seconds is sent again only when a
repeat is harmless: reads, schedule changes, termination and Fleet
deletion. CreateFleet, CreateStack, SendCommand and StartSession are
never repeated while their outcome is unknown. A bundle upload, an
evidence export and the receiver copy are each tried again from the
start after a broken session, and host downloads retry. The monitor
treats a host as lost after three failed rounds in a row.

Every agent must be online and installed before start. Inspect
commands-RANK.log, diagnostic-RANK and errors.log for failed hosts.
The controller targets survivors independently. If a peer fails, use the
instance IDs in nodes.json with AWS-RunShellScript on surviving nodes
only. For example, inspect `systemctl status width`, `journalctl -u width`
and `df -h /`. Do not restart a partial run or edit the original.

The bundle and large exports use short [Session Manager port forwards](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-working-with-sessions-start.html)
to a loopback-only file server. [Run Command output](https://docs.aws.amazon.com/systems-manager/latest/userguide/sysman-rc-setting-up-cwlogs.html)
can truncate at 24,000 characters. Only small status and digest responses
travel in command output. A plugin [disconnect report](https://github.com/aws/session-manager-plugin/issues/139)
and [local port collision report](https://github.com/aws/session-manager-plugin/issues/141)
illustrate why transfer failures must be expected. Use a trusted single-user
host. Port selection is not an exclusive reservation. Before uploading
private data, the controller checks that the peer returns the bundle digest
sent in the bootstrap command. The host checks the archive again before
extracting it. The controller passes the short-lived session response to
[the plugin](https://github.com/aws/session-manager-plugin/blob/mainline/src/sessionmanagerplugin/session/session.go)
through the environment. Keep debug logs and credentials private.

The agent serves files through [systemd socket activation](https://manpages.ubuntu.com/manpages/tenacious/man1/systemd-socket-activate.1.html).
Only accept an original after drain, clean receiver shutdown without
a WAL, digest verification and a done marker. Recheck telemetry locally
with `bin/fleet inspect "$RUN_DIR"`, where RUN_DIR is the
printed run directory. This checks telemetry only. Loss of the receiver
or controller can lose the original.

## Deadline and recovery

The clock starts before scheduling. The deadline is one hour for cart
and Deadline for FDB. Launch and work end eight minutes before it,
capture five minutes before it and cleanup at the deadline. Before CreateFleet a
one-time [Scheduler universal target](https://docs.aws.amazon.com/scheduler/latest/UserGuide/managing-targets-universal.html)
three minutes before the deadline, rounded down in UTC, requests [AWS-TerminateEC2Instance](https://docs.aws.amazon.com/systems-manager-automation-runbooks/latest/userguide/automation-aws-terminateec2instance.html)
by exact run tag. After validating all IDs the same schedule switches to
EC2 TerminateInstances directly, independent of host registration.
The schedule self-deletes after delivery. Delivery has minute precision.
IAM errors, tag visibility, outages, automation delays or an unreachable
controller during launch can still leave resources. No hard billing
deadline or remote verification is guaranteed.

On SIGINT, SIGTERM or SIGHUP the controller stops work and attempts
capture until five minutes before the deadline and diagnostics for up to 20 seconds.
Both must finish before the cleanup window. A canceled run still fails.
A hard kill or a lost connection can prevent recovery.

Normal exit, signal and errors all trigger targeted termination and
[DeleteFleets](https://docs.aws.amazon.com/AWSEC2/latest/APIReference/API_DeleteFleets.html).
The controller retries for up to five minutes within the original cleanup
deadline. It checks every known instance ID against the UrdrRun inventory,
requires all instances terminated and checks for zero tagged volumes.
It then removes the fallback schedule and verifies its absence with
GetSchedule. The local `verified` file records successful teardown only.

For each [instant Fleet](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/EC2-fleet-states.html)
the controller accepts a removed record or a matching tagged request
in the deleted state. AWS can still report deleted_terminating after
every instance has terminated. In that case the controller requires
instance IDs in that Fleet's receipt and the same independent checks
above. A missing instance, unknown Fleet ID or failed API read leaves
cleanup unconfirmed. The latest `cleanup.json` preserves the observed
states and any verification failure.

### Recheck or finish an interrupted run

Use the original account and the run ID or printed run directory. The commands
use plan.json, create-schedule.json and fleet.json. They never launch
instances and need neither the pool file nor local telemetry tools.

```sh
bin/fleet check-cleanup "$LOAD_RUN"
# Only to terminate a stopped or abandoned trial and remove its schedule
bin/fleet cleanup "$LOAD_RUN"
```

The first command only reads AWS and refreshes the local cleanup report.
The second can terminate live instances immediately. It checks the
recorded IDs and run tags, validates the schedule target before deletion
and tolerates a schedule that already expired. Both commands leave IAM
roles, instance profiles, security groups and launch templates under
operator control. These are pre-existing inputs and may be shared.
Never retry a launch to check cleanup.

If reconciliation fails, use the recorded account, first region in plan.json
and exact UrdrRun value. In the AWS console, filter instances and volumes by the exact UrdrRun tag.
Check the matching Scheduler entry and Automation history. Describe every
fleet ID in the fleet.json array. Instant fleets can be
absent from unfiltered lists. Recover a lost ID from the CreateFleet
CloudTrail event and client token. Confirm ownership before terminating
only those instance IDs and deleting only that fleet with termination
enabled. Recheck instances, disks and schedule. Escalate any orphaned
volume or unknown state before another run.
