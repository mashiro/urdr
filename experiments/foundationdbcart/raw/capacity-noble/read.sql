SET threads=1;
SET enable_external_access=false;
SELECT r.service_name,r.attributes->>'service.instance.id' AS instance_id,s.metric_name, count(*) AS points
FROM metric_points p JOIN metric_series s USING(series_key)
JOIN resources r ON r.resource_hash=s.resource_hash GROUP BY ALL ORDER BY 1,2,3;
