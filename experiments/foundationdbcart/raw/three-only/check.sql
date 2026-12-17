SET enable_external_access=false;
.mode list
SELECT r.attributes->>'urdr.fdb.phase' AS phase, count(DISTINCT trace_id) AS traces,
       count(*) AS spans, min(start_ts), max(start_ts)
FROM spans JOIN resources r USING(resource_hash)
GROUP BY ALL ORDER BY ALL;

SELECT r.attributes->>'urdr.fdb.phase' AS phase, service_name, count(*) AS spans
FROM spans JOIN resources r USING(resource_hash)
GROUP BY ALL ORDER BY ALL;

SELECT coalesce(s.attributes->>'phase',r.attributes->>'urdr.fdb.phase') AS phase,
       s.service_name, s.metric_name, s.temporality,
       max(coalesce(value_double,value_int)) AS max_cumulative
FROM metric_points p JOIN metric_series s USING(series_key)
JOIN resources r ON s.resource_hash=r.resource_hash
WHERE metric_name IN ('urdr.commands','urdr.events.applied','http_reqs','capacity_unsent')
GROUP BY ALL ORDER BY ALL;

SELECT r.service_name, r.attributes->>'service.instance.id' AS instance,
       count(DISTINCT metric_name) AS metrics, count(*) AS points
FROM metric_points p JOIN metric_series s USING(series_key)
JOIN resources r ON s.resource_hash=r.resource_hash GROUP BY ALL ORDER BY ALL;

WITH windows(phase,ms) AS (VALUES ('earlythree',1797305381189))
SELECT w.phase, r.service_name, r.attributes->>'service.instance.id' AS instance,
       count(DISTINCT metric_name) AS metrics, count(*) AS points
FROM metric_points p JOIN metric_series s USING(series_key)
JOIN resources r ON s.resource_hash=r.resource_hash
JOIN windows w ON epoch_ms(p.ts)>=w.ms+10000 AND epoch_ms(p.ts)<w.ms+50000
GROUP BY ALL ORDER BY ALL;

SELECT s.attributes->>'phase' AS block, s.attributes->>'rate' AS target,
       s.metric_name, min(p.ts), max(p.ts), max(coalesce(p.value_double,p.value_int)) AS peak
FROM metric_points p JOIN metric_series s USING(series_key)
WHERE s.service_name='urdr-k6' AND metric_name IN ('http_reqs','capacity_unsent','iterations','dropped_iterations')
GROUP BY ALL ORDER BY ALL;
