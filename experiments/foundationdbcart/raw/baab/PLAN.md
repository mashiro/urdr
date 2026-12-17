# Three holders first, recorded before the request

Use the local run copy of ed8d4eb with [this exact diff](order.diff)
and these five files (`bundle.sha256`). Use one fresh AWS Spot group,
three c6a.xlarge nodes with 50 GB medium disks. This previously used
4-vCPU, 8 GiB type excludes the last interrupted c7i pool. SkyPilot
chooses the location automatically by price. Keep the same machines for
all blocks. No second submission, no mixing groups. Work cutoff at
1,500 s, independent cleanup at 1,560 s, total 1,800 s from arming.
Reserve at most USD 0.2019 with extras and keep the daily estimate below
USD 3. Verify zero active clusters and costs before submission.

Run the three-holder 64/s screen and the three-holder ascending block
first. Recover their audits before the two-holder 64/s screen and
two-holder ascending block. The two descending repeats run two then
three, giving BAAB for measured sweeps. Use 256, 512, 1024 and 2048/s
ascending. Keep the original common reverse selection and 550-second
decision, 10 s warmup and 40 s measured windows. Keep every placement,
traffic, full SQL/ACK audit and scale-out gate in CAPACITY_TRANSITIONS.md,
CAPACITY_CLI.md and CAPACITY.md. Incomplete pairs cannot establish a
capacity multiplier. The run copy changes only the order, corresponding
first-rank and reverse anchors, test and prior alternate type selectors.
The order test failed before the change and passed afterward.
