SET enable_external_access=false;
.mode list
WITH windows(rate, ms) AS (VALUES (512,1797315684758),(640,1797315938371))
SELECT w.rate, r.service_name, r.attributes->>'service.instance.id' AS instance,
       count(DISTINCT metric_name) AS metrics, count(*) AS points,
       max(p.count) FILTER (WHERE s.metric_name='urdr.fdb.http.duration') AS peak_cumulative_rpc_count,
       count(DISTINCT p.ts) FILTER (WHERE s.metric_name='system.cpu.time') AS cpu_times
FROM metric_points p JOIN metric_series s USING(series_key)
JOIN resources r ON s.resource_hash=r.resource_hash
JOIN windows w ON epoch_ms(p.ts)>=w.ms+10000 AND epoch_ms(p.ts)<w.ms+50000
GROUP BY ALL ORDER BY ALL;
WITH windows(rate, ms) AS (VALUES (512,1797315684758),(640,1797315938371))
SELECT w.rate, r.service_name, r.attributes->>'service.instance.id' AS instance,
       count(DISTINCT trace_id) AS sampled_traces, count(*) AS sampled_spans,
       count(*) FILTER (WHERE name LIKE '%/CommitDecision') AS sampled_commit_rpcs
FROM spans JOIN resources r USING(resource_hash) JOIN windows w ON epoch_ms(start_ts)>=w.ms+10000 AND epoch_ms(start_ts)<w.ms+50000
GROUP BY ALL ORDER BY ALL;
SELECT service_name, count(DISTINCT trace_id) AS traces, count(*) AS spans FROM spans JOIN resources USING(resource_hash) GROUP BY ALL ORDER BY ALL;
SELECT s.attributes->>'rate' AS target, s.metric_name, max(coalesce(p.value_double,p.value_int)) AS peak
FROM metric_points p JOIN metric_series s USING(series_key)
WHERE s.service_name='urdr-k6' AND metric_name IN ('http_reqs','capacity_unsent','iterations','dropped_iterations')
GROUP BY ALL ORDER BY ALL;
SELECT count(DISTINCT trace_id) AS traces, count(*) AS spans FROM spans;
SELECT count(*) AS points FROM metric_points;
SELECT r.attributes->>'service.instance.id' AS instance, p.start_ts,
       max(p.count) AS peak_rpc_count
FROM metric_points p JOIN metric_series s USING(series_key)
JOIN resources r ON r.resource_hash=s.resource_hash
WHERE s.service_name='urdr-fdb-gateway' AND s.metric_name='urdr.fdb.http.duration'
GROUP BY ALL ORDER BY ALL;
