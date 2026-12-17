create temp table stages as select * from read_json_auto('windows.json');
create temp table perf as
with series as (
select i,r.attributes->>'service.instance.id' host,metric_name m, p.series_key, a.attributes->>'state' state,a.attributes->>'device' device,
avg(value_double) cpu,(max(value_int)-min(value_int))/(max(epoch(ts))-min(epoch(ts)))/1e6 mb,count(*) samples
from metric_points p join metric_series a using(series_key) join resources r using(resource_hash)
join stages on epoch(ts) between t and e
where metric_name in ('system.cpu.utilization','system.network.io','system.disk.io')
group by all)
select i,host,round(100*(1-avg(cpu) filter(state='idle')),1) busy,round(100*avg(cpu) filter(state='wait'),1) waitpct,round(sum(mb) filter(m='system.disk.io' and device='nvme0n1'),2) disk,round(sum(mb) filter(m='system.network.io' and device!='lo'),2) net,min(samples) samples
from series group by all;
copy (select * from perf order by i,host) to 'metrics.csv' (header);
copy (select i,split_part(name,'/',3) op,count(*) spans,round(quantile_cont(epoch(end_ts-start_ts)*1000,.95),2) p95 from spans join stages on epoch(start_ts) between t and e group by all order by i,op) to 'spans.csv' (header);
