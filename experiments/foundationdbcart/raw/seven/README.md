# Seven-host ascent interrupted on 15 December 2026

**No seven-host window was recovered.** SkyPilot explicitly attributed
the unhealthy cluster to one or more terminated nodes in two refreshed
status responses. The records do not identify the lost ranks, exact count,
cause or instant. Spot interruption is possible but unconfirmed. No
replacement was requested. The group was removed.

## Run and evidence

The plan, isolated tests and staged hashes were saved at 7beb968 before
submission. The Gateway and driver binaries and k6 scenario match the
[previous ascent](../ascent/README.md). The change dedicated ranks 0–2 to
FDB and 3–4 to separate Gateways, with the App, proxy, SQL, subscriber and
audit on 5 and k6 plus otelop on 6. Each rank had a Collector and sampler.
The existing proxy rotates per RPC and excludes peers after transport
errors. Both private readiness checks precede proxy startup. Only the
intended placement is known. No remote process or trace proof survived.

| UTC | Evidence |
|---|---|
| 04:28:56.808 | Original deadline armed. The two launch rows in requests.json are the controller's dry run before arming and one real submission after arming. |
| 04:32:39–43 | Job ID 1 returned and group.json showed seven Spot c7i.xlarge in Ubuntu 24.04 containers with 50 GB medium disks. |
| 04:33:08 | Detached completion observer submitted after queue reported the workload running. |
| 04:34:43 / 04:35:07 | Last successful and first failed queue request creation times. Repeated reads followed. Neither job was submitted again. |
| 04:37:37 / 04:38:45 | SkyPilot status timestamps. Both responses reported INIT, unhealthy and at least one terminated node. |
| 04:39:13 | After confirmation the operator interrupted the local controller to enter its bounded recovery handler. |
| 04:39:14–50 | Drain and fallback export requests failed. Diagnostic job log access also failed with ClusterNotUpError. |
| 04:40:56 / 04:41:49 | Targeted removal and cleanup retry after local timeouts. Server history recorded the first succeeded and second failed. |
| 04:42:37 | Matching refreshed status absent and cost report TERMINATED, 820.5 s after arming. A subsequent global refresh also returned an empty list. |

The local capture marker proves only the attempt. Neither the driver
file nor a monitor file, SQL/ACK proof or closed otelop DuckDB arrived.
The number of stages reached, both Gateway traffic shares, FDB movement,
lag, CPU and throughput are unknown. No post-loss data was admitted.
There is no comparison with 4c24f34. The existing three-host result
stays separate. The abnormal-state warning about attempted autodown
cancellation reinforces the need for explicit targeted removal.

## Accounting and replay

SkyPilot estimated USD 0.03355489 for 814 seconds at USD 0.0212 per
node-hour in eu-west-3c. Add USD 0.03165556 at 0.02 per node-hour for
USD 0.06521044. The rolling total including the previous USD 0.3145025
was USD 0.37971294. Taxes, unmetered transfers and any internal
provisioning overlap are unknown. No cost threshold stopped this run.

Run `shasum -a 256 -c MANIFEST.sha256` in this directory. requests.json
lists server request creation and final state, local-times.json lists
client file modification times, and unhealthy.json preserves exact
status reasons. diagnostics.log contains filtered excerpts from job 1
and stored API request logs. The local paths under the experiment are
.local/urdr-width-1797308926 and .local/seven. Keep them private.
The offline command at 7beb968 is `python3 -IBS lock.py bash capacity-unit.sh`
with the established LOAD_LOCK. It uses fake CLI responses and stub
services. It cannot demonstrate live traffic, failover or capture after
physical loss.
